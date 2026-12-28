//! Atomic, checksummed manifest persistence for the logical CDC log (`cdc/manifest.current`).

use super::view_log::fault::{Step, reached};
use std::fs::File;
use std::io::Write;
use std::path::{Path, PathBuf};

use crate::cdc::{CdcSlot, CdcSubscription, CdcTableSubscription};
use crate::checksum::crc32c;
use crate::error::{Error, Result};
use crate::private_fs;
use crate::storage::usage::Growth;
use crate::types::{
    TableId, TableSchema, decode_str, encode_str, read_slice, read_u8, read_u32, read_u64,
};

pub const MANIFEST_MAGIC: [u8; 4] = *b"FDSM";
pub const MANIFEST_FORMAT_VERSION: u32 = 1;

/// Smallest on-disk size of one encoded `CdcSegmentMeta`:
/// `seg_id` + `min_commit_ts` + `max_commit_ts` + `min_wall_time_ms` + `max_wall_time_ms` +
/// `data_end_offset` + `byte_len` (7 * u64) + `frame_count` (u32) + `sealed` (u8) +
/// `table_bytes` u32 count = 65 bytes.
const MIN_ENCODED_SEGMENT_META_LEN: usize = 7 * 8 + 4 + 1 + 4;
/// Encoded size of one `(TableId, u64)` pair.
const ENCODED_TABLE_U64_LEN: usize = 4 + 8;

// Name prefix, bookmark, generation, pending flag and scope tag.
const MIN_ENCODED_SLOT_LEN: usize = 4 + 8 + 8 + 1 + 1;
pub const MANIFEST_CURRENT_FILE: &str = "manifest.current";

/// Persistent metadata for a single `.clog` segment in `manifest.current`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcSegmentMeta {
    pub seg_id: u64,
    pub min_commit_ts: u64,
    pub max_commit_ts: u64,
    pub min_wall_time_ms: u64,
    pub max_wall_time_ms: u64,
    /// End offset of frame payload data (equals `byte_len` while active; equals `index_offset` once sealed).
    pub data_end_offset: u64,
    /// Total file size in bytes (including sparse index + footer once sealed).
    pub byte_len: u64,
    pub frame_count: u32,
    pub sealed: bool,
    /// Sorted, unique `(TableId, encoded_entry_bytes)` attributed to frames in this segment.
    pub table_bytes: Vec<(TableId, u64)>,
}

impl CdcSegmentMeta {
    /// Encoded entry bytes in this segment belonging to `table_id`.
    pub fn bytes_for_table(&self, table_id: TableId) -> u64 {
        self.table_bytes
            .binary_search_by_key(&table_id, |&(tid, _)| tid)
            .map_or(0, |idx| self.table_bytes[idx].1)
    }

    /// Whether this segment may contain any frame matching `filter`.
    ///
    /// Segments with `frame_count > 0` and empty `table_bytes` (only possible in raw framing
    /// tests) return `true` conservatively.
    pub fn may_match_tables(&self, filter: &std::collections::HashSet<TableId>) -> bool {
        if self.frame_count == 0 || filter.is_empty() {
            return false;
        }
        if self.table_bytes.is_empty() {
            return true;
        }
        self.table_bytes
            .iter()
            .any(|&(tid, _)| filter.contains(&tid))
    }
}

/// Persistent state of the `cdc/` directory.
#[derive(Debug, Clone, PartialEq)]
pub struct CdcManifest {
    pub format_version: u32,
    pub seq: u64,
    pub next_seg_id: u64,
    pub flushed_commit_ts: u64,
    /// Physical inclusive lower bound of `commit_ts` surviving on disk after leading segment GC.
    /// `0` means no committed segments have been pruned from the start of history.
    pub min_available_commit_ts: u64,
    /// First cut continuously recorded for all existing and future base tables, or `0` when
    /// `AllTables` recording is inactive.
    pub all_tables_complete_from: u64,
    /// Inclusive lower bound of complete `AllTables` history (advances when any individual table
    /// expires or a non-leading segment is unlinked/compacted).
    pub all_tables_min_available: u64,
    pub next_generation: u64,
    pub reseed_through: u64,
    pub pending_gap: bool,
    /// Per-table inclusive first cut continuously recorded (sorted unique `TableId`, value > 0).
    pub table_complete_from: Vec<(TableId, u64)>,
    /// Per-table logical expiration floor (sorted unique `TableId`, value > 0).
    pub table_min_available: Vec<(TableId, u64)>,
    pub segments: Vec<CdcSegmentMeta>,
    pub slots: Vec<CdcSlot>,
}

#[inline]
pub(crate) fn min_nonzero(a: u64, b: u64) -> u64 {
    match (a, b) {
        (0, x) | (x, 0) => x,
        (x, y) => x.min(y),
    }
}

impl CdcManifest {
    pub fn initial() -> Self {
        Self {
            format_version: MANIFEST_FORMAT_VERSION,
            seq: 0,
            next_seg_id: 1,
            flushed_commit_ts: 0,
            min_available_commit_ts: 0,
            all_tables_complete_from: 0,
            all_tables_min_available: 0,
            next_generation: 1,
            reseed_through: 0,
            pending_gap: false,
            table_complete_from: Vec::new(),
            table_min_available: Vec::new(),
            segments: Vec::new(),
            slots: Vec::new(),
        }
    }

    /// Look up `table_complete_from[tid]`.
    pub fn table_complete_from_of(&self, tid: TableId) -> Option<u64> {
        self.table_complete_from
            .binary_search_by_key(&tid, |&(id, _)| id)
            .ok()
            .map(|idx| self.table_complete_from[idx].1)
    }

    /// Look up `table_min_available[tid]` (`0` if unset).
    pub fn table_min_available_of(&self, tid: TableId) -> u64 {
        self.table_min_available
            .binary_search_by_key(&tid, |&(id, _)| id)
            .map_or(0, |idx| self.table_min_available[idx].1)
    }

    /// Set or tighten (take the earlier nonzero start) `table_complete_from[tid]`.
    pub fn set_table_complete_from_min(&mut self, tid: TableId, ts: u64) {
        if ts == 0 {
            return;
        }
        match self
            .table_complete_from
            .binary_search_by_key(&tid, |&(id, _)| id)
        {
            Ok(idx) => {
                self.table_complete_from[idx].1 = self.table_complete_from[idx].1.min(ts);
            }
            Err(idx) => self.table_complete_from.insert(idx, (tid, ts)),
        }
    }

    /// Ensure `table_complete_from[tid]` has a nonzero value, initializing to `ts` only if absent
    /// (and `all_tables_complete_from == 0`).
    pub fn init_table_complete_from(&mut self, tid: TableId, ts: u64) {
        if ts == 0 || self.all_tables_complete_from != 0 {
            return;
        }
        if let Err(idx) = self
            .table_complete_from
            .binary_search_by_key(&tid, |&(id, _)| id)
        {
            self.table_complete_from.insert(idx, (tid, ts));
        }
    }

    /// Remove `table_complete_from[tid]`.
    pub fn remove_table_complete_from(&mut self, tid: TableId) {
        if let Ok(idx) = self
            .table_complete_from
            .binary_search_by_key(&tid, |&(id, _)| id)
        {
            self.table_complete_from.remove(idx);
        }
    }

    /// Monotonically raise `table_min_available[tid]` to at least `ts`.
    pub fn raise_table_min_available(&mut self, tid: TableId, ts: u64) {
        if ts == 0 {
            return;
        }
        match self
            .table_min_available
            .binary_search_by_key(&tid, |&(id, _)| id)
        {
            Ok(idx) => {
                self.table_min_available[idx].1 = self.table_min_available[idx].1.max(ts);
            }
            Err(idx) => self.table_min_available.insert(idx, (tid, ts)),
        }
    }

    /// Earliest continuous recording start across `all_tables_complete_from` and all
    /// `table_complete_from` entries (`0` if nothing is actively recording).
    pub fn earliest_active_recording_floor(&self) -> u64 {
        let mut floor = self.all_tables_complete_from;
        for &(_, ts) in &self.table_complete_from {
            floor = min_nonzero(floor, ts);
        }
        floor
    }

    /// Effective continuous recording start for `tid` (`0` if `tid` is not continuously recorded).
    pub fn effective_recording_from_table(&self, tid: TableId) -> u64 {
        min_nonzero(
            self.all_tables_complete_from,
            self.table_complete_from_of(tid).unwrap_or(0),
        )
    }

    /// Inclusive availability floor for one base table `tid` given committed head `latest`.
    pub fn coverage_floor_for_table(&self, tid: TableId, latest: u64) -> u64 {
        self.coverage_floor_since(tid, self.effective_recording_from_table(tid), latest)
    }

    /// [`Self::coverage_floor_for_table`] if every change to `tid` was recorded from `rec_from` on
    /// (`0` if it is not recorded).
    pub(crate) fn coverage_floor_since(&self, tid: TableId, rec_from: u64, latest: u64) -> u64 {
        if rec_from == 0 || self.pending_gap {
            return latest.saturating_add(1);
        }
        self.min_available_commit_ts
            .max(self.table_min_available_of(tid))
            .max(rec_from)
            .max(self.reseed_through.saturating_add(1))
    }

    /// Inclusive availability floor for a set of base tables (`0` if `tables` is empty, e.g., a
    /// constant view).
    pub fn coverage_floor_for_tables(&self, tables: &[TableId], latest: u64) -> u64 {
        if tables.is_empty() {
            return 0;
        }
        tables
            .iter()
            .map(|&tid| self.coverage_floor_for_table(tid, latest))
            .max()
            .unwrap_or(0)
    }

    /// Inclusive availability floor for `AllTables`.
    pub fn coverage_floor_for_all_tables(&self, latest: u64) -> u64 {
        if self.all_tables_complete_from == 0 || self.pending_gap {
            return latest.saturating_add(1);
        }
        self.min_available_commit_ts
            .max(self.all_tables_min_available)
            .max(self.all_tables_complete_from)
            .max(self.reseed_through.saturating_add(1))
    }

    /// Inclusive availability floor for a base-table [`CdcSubscription`].
    pub fn coverage_floor_for_subscription(&self, sub: &CdcSubscription, latest: u64) -> u64 {
        match sub {
            CdcSubscription::AllTables => self.coverage_floor_for_all_tables(latest),
            CdcSubscription::Tables(tables) => {
                let ids: Vec<TableId> = tables.iter().map(|t| t.table_id).collect();
                self.coverage_floor_for_tables(&ids, latest)
            }
            CdcSubscription::View { .. } => 0,
        }
    }

    /// Check whether `next` is covered for base-table subscription `sub`, returning
    /// `Error::CdcSlotExpired` with the exact inclusive floor if not.
    pub fn check_coverage_for_subscription(
        &self,
        name: &str,
        sub: &CdcSubscription,
        next: u64,
        latest: u64,
    ) -> Result<()> {
        let floor = self.coverage_floor_for_subscription(sub, latest);
        if self.pending_gap || next < floor {
            return Err(Error::CdcSlotExpired {
                slot: name.into(),
                requested_ts: next,
                min_available_ts: floor,
            });
        }
        Ok(())
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(&self.seq.to_le_bytes());
        body.extend_from_slice(&self.next_seg_id.to_le_bytes());
        body.extend_from_slice(&self.flushed_commit_ts.to_le_bytes());
        body.extend_from_slice(&self.min_available_commit_ts.to_le_bytes());
        body.extend_from_slice(&self.all_tables_complete_from.to_le_bytes());
        body.extend_from_slice(&self.all_tables_min_available.to_le_bytes());
        body.extend_from_slice(&self.next_generation.to_le_bytes());
        body.extend_from_slice(&self.reseed_through.to_le_bytes());
        body.push(self.pending_gap as u8);

        body.extend_from_slice(&(self.table_complete_from.len() as u32).to_le_bytes());
        for &(tid, ts) in &self.table_complete_from {
            body.extend_from_slice(&tid.0.to_le_bytes());
            body.extend_from_slice(&ts.to_le_bytes());
        }
        body.extend_from_slice(&(self.table_min_available.len() as u32).to_le_bytes());
        for &(tid, ts) in &self.table_min_available {
            body.extend_from_slice(&tid.0.to_le_bytes());
            body.extend_from_slice(&ts.to_le_bytes());
        }

        body.extend_from_slice(&(self.segments.len() as u32).to_le_bytes());
        for seg in &self.segments {
            body.extend_from_slice(&seg.seg_id.to_le_bytes());
            body.extend_from_slice(&seg.min_commit_ts.to_le_bytes());
            body.extend_from_slice(&seg.max_commit_ts.to_le_bytes());
            body.extend_from_slice(&seg.min_wall_time_ms.to_le_bytes());
            body.extend_from_slice(&seg.max_wall_time_ms.to_le_bytes());
            body.extend_from_slice(&seg.data_end_offset.to_le_bytes());
            body.extend_from_slice(&seg.byte_len.to_le_bytes());
            body.extend_from_slice(&seg.frame_count.to_le_bytes());
            body.push(u8::from(seg.sealed));
            body.extend_from_slice(&(seg.table_bytes.len() as u32).to_le_bytes());
            for &(tid, bytes) in &seg.table_bytes {
                body.extend_from_slice(&tid.0.to_le_bytes());
                body.extend_from_slice(&bytes.to_le_bytes());
            }
        }

        body.extend_from_slice(&(self.slots.len() as u32).to_le_bytes());
        for slot in &self.slots {
            encode_str(&slot.name, &mut body);
            body.extend_from_slice(&slot.acked_commit_ts.to_le_bytes());
            body.extend_from_slice(&slot.generation.to_le_bytes());
            body.push(slot.bootstrap_pending as u8);
            match &slot.subscription {
                CdcSubscription::AllTables => body.push(0),
                CdcSubscription::View { predicate, .. } => {
                    body.push(2);
                    body.extend_from_slice(&slot.view_epoch.unwrap().to_le_bytes());
                    body.extend_from_slice(&slot.expired_at.unwrap_or(0).to_le_bytes());
                    body.extend_from_slice(&slot.definition);
                    slot.schemas[0].encode(&mut body);
                    body.push(predicate.is_some() as u8);
                    if let Some(sql) = predicate {
                        encode_str(sql, &mut body);
                    }
                }
                CdcSubscription::Tables(tables) => {
                    body.push(1);
                    body.extend_from_slice(&(tables.len() as u32).to_le_bytes());
                    for (table, schema) in tables.iter().zip(&slot.schemas) {
                        schema.encode(&mut body);
                        body.push(table.predicate.is_some() as u8);
                        if let Some(sql) = &table.predicate {
                            encode_str(sql, &mut body);
                        }
                    }
                }
            }
        }

        let crc = crc32c(&body);
        let mut out = Vec::with_capacity(12 + body.len());
        out.extend_from_slice(&MANIFEST_MAGIC);
        out.extend_from_slice(&self.format_version.to_le_bytes());
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(&body);
        out
    }

    pub fn decode(bytes: &[u8], path: &Path) -> Result<Self> {
        let mut cur = bytes;
        // The reported `offset` must be evaluated *live*, so `at` is a parameter rather than a
        // capture (F-033). A closure that captured `cur` instead froze `cur.len()` at its
        // definition under edition-2021 precise capture, so every `CdcCorrupt` raised here
        // reported `offset: 0` no matter how far decoding had progressed. Callers pass the
        // remaining slice as it stood at the start of the offending field: the `read_*` helpers
        // leave `cur` untouched on failure, so passing `cur` after a failed read already names
        // that field's first byte, while a check that *validates* an already-consumed field
        // passes the slice saved before reading it. (`decode_str` is the one partial consumer:
        // a failure in its payload reports the offset just past its length prefix.)
        let corrupt = |at: &[u8], reason: String| Error::CdcCorrupt {
            path: path.to_path_buf(),
            offset: (bytes.len() - at.len()) as u64,
            reason,
        };
        if bytes.len() < 12 {
            return Err(corrupt(
                bytes,
                "manifest shorter than 12-byte header".into(),
            ));
        }
        let magic = read_slice(&mut cur, 4).map_err(|e| corrupt(cur, e.to_string()))?;
        if magic != MANIFEST_MAGIC {
            return Err(corrupt(bytes, "invalid manifest magic".into()));
        }
        let format_version = read_u32(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
        if format_version != MANIFEST_FORMAT_VERSION {
            return Err(Error::UnsupportedFormatVersion {
                found: format_version,
                expected: MANIFEST_FORMAT_VERSION,
            });
        }
        let expected_crc = read_u32(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
        let actual_crc = crc32c(cur);
        if actual_crc != expected_crc {
            return Err(corrupt(
                cur,
                format!(
                    "manifest CRC32C mismatch (expected 0x{expected_crc:08x}, got 0x{actual_crc:08x})"
                ),
            ));
        }

        let seq = read_u64(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
        let next_seg_id = read_u64(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
        let flushed_commit_ts = read_u64(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
        let min_available_commit_ts =
            read_u64(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
        let all_tables_complete_from =
            read_u64(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
        let all_tables_min_available =
            read_u64(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
        let next_generation = read_u64(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
        let reseed_through = read_u64(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
        let pending_gap = read_u8(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
        if pending_gap > 1 || next_generation == 0 {
            return Err(corrupt(cur, "invalid CDC generation or gap marker".into()));
        }
        let pending_gap = pending_gap != 0;

        let decode_table_u64_list = |cur: &mut &[u8], kind: &str| -> Result<Vec<(TableId, u64)>> {
            let count_at = *cur;
            let count = read_u32(cur).map_err(|e| corrupt(cur, e.to_string()))? as usize;
            if count > cur.len() / ENCODED_TABLE_U64_LEN {
                return Err(corrupt(
                    count_at,
                    format!(
                        "{kind} count {count} exceeds the {} bytes remaining",
                        cur.len()
                    ),
                ));
            }
            let mut list: Vec<(TableId, u64)> = Vec::with_capacity(count);
            for _ in 0..count {
                let entry_at = *cur;
                let tid = TableId(read_u32(cur).map_err(|e| corrupt(cur, e.to_string()))?);
                let val = read_u64(cur).map_err(|e| corrupt(cur, e.to_string()))?;
                if tid.0 == 0 || val == 0 || list.last().is_some_and(|&(prev, _)| prev >= tid) {
                    return Err(corrupt(
                        entry_at,
                        format!("invalid or unordered {kind} entry"),
                    ));
                }
                list.push((tid, val));
            }
            Ok(list)
        };

        let table_complete_from = decode_table_u64_list(&mut cur, "table_complete_from")?;
        let table_min_available = decode_table_u64_list(&mut cur, "table_min_available")?;

        let seg_count_at = cur;
        let seg_count = read_u32(&mut cur).map_err(|e| corrupt(cur, e.to_string()))? as usize;
        if seg_count > cur.len() / MIN_ENCODED_SEGMENT_META_LEN {
            return Err(corrupt(
                seg_count_at,
                format!(
                    "segment count {seg_count} exceeds the {} bytes remaining",
                    cur.len()
                ),
            ));
        }
        let mut segments = Vec::with_capacity(seg_count);
        for _ in 0..seg_count {
            let seg_id = read_u64(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
            let min_commit_ts = read_u64(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
            let max_commit_ts = read_u64(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
            let min_wall_time_ms = read_u64(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
            let max_wall_time_ms = read_u64(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
            let data_end_offset = read_u64(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
            let byte_len = read_u64(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
            let frame_count = read_u32(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
            let sealed_at = cur;
            let sealed_byte = read_u8(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
            if sealed_byte > 1 {
                return Err(corrupt(
                    sealed_at,
                    format!("invalid sealed flag {sealed_byte}"),
                ));
            }
            let table_bytes = decode_table_u64_list(&mut cur, "segment table_bytes")?;
            segments.push(CdcSegmentMeta {
                seg_id,
                min_commit_ts,
                max_commit_ts,
                min_wall_time_ms,
                max_wall_time_ms,
                data_end_offset,
                byte_len,
                frame_count,
                sealed: sealed_byte == 1,
                table_bytes,
            });
        }

        let slot_count_at = cur;
        let slot_count = read_u32(&mut cur).map_err(|e| corrupt(cur, e.to_string()))? as usize;
        if slot_count > cur.len() / MIN_ENCODED_SLOT_LEN {
            return Err(corrupt(
                slot_count_at,
                format!(
                    "slot count {slot_count} exceeds the {} bytes remaining",
                    cur.len()
                ),
            ));
        }
        let mut slots = Vec::with_capacity(slot_count);
        for _ in 0..slot_count {
            let name = decode_bounded_str(&mut cur, MAX_SLOT_NAME_LEN)
                .map_err(|e| corrupt(cur, e.to_string()))?;
            let acked_commit_ts = read_u64(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
            let generation = read_u64(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
            let pending = read_u8(&mut cur).map_err(|e| corrupt(cur, e.to_string()))?;
            if pending > 1
                || generation == 0
                || generation >= next_generation
                || name.is_empty()
                || acked_commit_ts == u64::MAX
                || slots
                    .iter()
                    .any(|s: &CdcSlot| s.name == name || s.generation == generation)
            {
                return Err(corrupt(cur, "invalid or duplicate slot metadata".into()));
            }
            let mut schemas = Vec::new();
            let at = cur;
            let mut view_epoch = None;
            let mut expired_at = None;
            let mut definition = Vec::new();
            let subscription = match read_u8(&mut cur).map_err(|e| corrupt(cur, e.to_string()))? {
                0 => CdcSubscription::AllTables,
                1 => {
                    let at = cur;
                    let count =
                        read_u32(&mut cur).map_err(|e| corrupt(cur, e.to_string()))? as usize;
                    if count == 0 || count > cur.len() / 15 {
                        return Err(corrupt(at, format!("invalid table filter count {count}")));
                    }
                    let mut tables = Vec::new();
                    for _ in 0..count {
                        let at = cur;
                        let schema = TableSchema::decode(&mut cur)
                            .map_err(|e| corrupt(at, e.to_string()))?;
                        schema.validate().map_err(|e| corrupt(at, e.to_string()))?;
                        let mut canonical = Vec::new();
                        schema.encode(&mut canonical);
                        if !at.starts_with(&canonical)
                            || schema.table_id.0 == 0
                            || schema.table_id.is_temp()
                            || schema.version == 0
                            || schemas
                                .last()
                                .is_some_and(|s: &TableSchema| s.table_id >= schema.table_id)
                        {
                            return Err(corrupt(at, "invalid table binding".into()));
                        }
                        let at = cur;
                        let predicate =
                            match read_u8(&mut cur).map_err(|e| corrupt(cur, e.to_string()))? {
                                0 => None,
                                1 => {
                                    let sql = decode_bounded_str(&mut cur, MAX_PREDICATE_LEN)
                                        .map_err(|e| corrupt(cur, e.to_string()))?;
                                    if sql.trim().is_empty() {
                                        return Err(corrupt(at, "invalid predicate length".into()));
                                    }
                                    Some(sql)
                                }
                                _ => return Err(corrupt(at, "invalid predicate tag".into())),
                            };
                        tables.push(CdcTableSubscription {
                            table_id: schema.table_id,
                            predicate,
                        });
                        schemas.push(schema);
                    }
                    CdcSubscription::Tables(tables)
                }
                2 => {
                    let epoch = read_u64(&mut cur).map_err(|e| corrupt(at, e.to_string()))?;
                    let floor = read_u64(&mut cur).map_err(|e| corrupt(at, e.to_string()))?;
                    view_epoch = Some(epoch);
                    expired_at = (floor != 0).then_some(floor);
                    let start = cur;
                    let entry = crate::page::meta::ViewCatalogEntry::decode(&mut cur)
                        .map_err(|e| corrupt(at, e.to_string()))?;
                    entry.encode(&mut definition);
                    let view_id = entry.view_id;
                    let schema =
                        TableSchema::decode(&mut cur).map_err(|e| corrupt(at, e.to_string()))?;
                    let mut canonical = definition.clone();
                    schema.encode(&mut canonical);
                    if epoch == 0
                        || epoch > generation
                        || view_id.0 == 0
                        || schema.table_id.0 != view_id.0
                        || schema.version != 1
                        || schema.name != entry.name
                        || !start.starts_with(&canonical)
                        || !schema
                            .columns
                            .iter()
                            .map(|c| &c.name)
                            .eq(&entry.output_names)
                        || (floor != 0 && floor <= acked_commit_ts + 1)
                    {
                        return Err(corrupt(at, "invalid view slot binding".into()));
                    }
                    schemas.push(schema);
                    let predicate =
                        match read_u8(&mut cur).map_err(|e| corrupt(at, e.to_string()))? {
                            0 => None,
                            1 => Some(
                                decode_bounded_str(&mut cur, MAX_PREDICATE_LEN)
                                    .map_err(|e| corrupt(at, e.to_string()))?,
                            ),
                            _ => return Err(corrupt(at, "invalid predicate tag".into())),
                        };
                    if predicate.as_ref().is_some_and(|p| p.trim().is_empty()) {
                        return Err(corrupt(at, "empty view predicate".into()));
                    }
                    CdcSubscription::View { view_id, predicate }
                }
                tag => return Err(corrupt(at, format!("invalid subscription tag {tag}"))),
            };
            slots.push(CdcSlot {
                name,
                acked_commit_ts,
                generation,
                bootstrap_pending: pending != 0,
                subscription,
                view_epoch,
                expired_at,
                definition,
                schemas,
            });
        }
        if !cur.is_empty() {
            return Err(corrupt(
                cur,
                format!("manifest has {} trailing bytes", cur.len()),
            ));
        }

        Ok(Self {
            format_version,
            seq,
            next_seg_id,
            flushed_commit_ts,
            min_available_commit_ts,
            all_tables_complete_from,
            all_tables_min_available,
            next_generation,
            reseed_through,
            pending_gap,
            table_complete_from,
            table_min_available,
            segments,
            slots,
        })
    }
}

pub(super) const MAX_SLOT_NAME_LEN: usize = 1024;
pub(super) const MAX_PREDICATE_LEN: usize = 1 << 20;

/// Decode a string after checking its length prefix against `max`, before allocating for it.
fn decode_bounded_str(cur: &mut &[u8], max: usize) -> Result<String> {
    let len = read_u32(&mut &**cur)? as usize;
    if len > max {
        return Err(Error::InvalidSchema(format!(
            "string of {len} bytes exceeds the {max} byte limit"
        )));
    }
    decode_str(cur)
}

/// A segment rebuild loses the manifest allocator. Reserve a lower bound before
/// publishing a generation so even that fallback cannot reuse a destination receipt.
pub(super) fn reserve_generation(dir: &Path, next: u64) -> Result<()> {
    let path = dir.join("generation.tmp");
    let current = dir.join("generation.floor");
    let mut f = private_fs::create(&path)?;
    private_fs::keep_mode(&f, &current)?;
    let bytes = next.to_le_bytes();
    f.write_all(&bytes)?;
    f.write_all(&crc32c(&bytes).to_le_bytes())?;
    f.sync_all()?;
    std::fs::rename(path, current)?;
    sync_dir(dir)
}

pub(super) fn generation_floor(dir: &Path) -> Result<u64> {
    let path = dir.join("generation.floor");
    let bytes = match std::fs::read(&path) {
        Ok(bytes) => bytes,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(1),
        Err(e) => return Err(e.into()),
    };
    if bytes.len() != 12 || crc32c(&bytes[..8]).to_le_bytes() != bytes[8..] {
        return Err(Error::CdcCorrupt {
            path,
            offset: 0,
            reason: "invalid slot generation floor".into(),
        });
    }
    Ok(u64::from_le_bytes(bytes[..8].try_into().unwrap()))
}

/// Atomically persist `manifest.current` via temp file + `sync_all` + `rename` + directory `fsync`.
pub fn write_manifest_atomic(cdc_dir: &Path, manifest: &mut CdcManifest) -> Result<()> {
    write_manifest_counted(cdc_dir, manifest, |_| None)
}

/// `count` learns the length of the new manifest, which is next to the old one for a moment. Its
/// result is held until the file is written.
pub(super) fn write_manifest_counted(
    cdc_dir: &Path,
    manifest: &mut CdcManifest,
    count: impl FnOnce(u64) -> Option<Growth>,
) -> Result<()> {
    manifest.seq = manifest.seq.saturating_add(1);
    let bytes = manifest.encode();
    let _growth = count(bytes.len() as u64);
    let tmp_path = cdc_dir.join(format!("manifest.{}.tmp", manifest.seq));
    let current_path = cdc_dir.join(MANIFEST_CURRENT_FILE);

    reached(cdc_dir, Step::SlotsWrite)?;
    {
        let mut f = private_fs::create(&tmp_path)?;
        private_fs::keep_mode(&f, &current_path)?;
        f.write_all(&bytes)?;
        f.sync_all()?;
    }
    reached(cdc_dir, Step::SlotsRename)?;
    std::fs::rename(&tmp_path, &current_path)?;
    reached(cdc_dir, Step::SlotsDirSync)?;
    sync_dir(cdc_dir)?;
    Ok(())
}

/// Outcome of [`load_manifest`].
#[derive(Debug, Clone, PartialEq)]
pub enum ManifestLoad {
    /// A CRC-verified manifest.
    ///
    /// `adopted_tmp_seq` is `Some(seq)` when `manifest.current` was missing or undecodable and
    /// the verified `manifest.<seq>.tmp` was adopted and promoted in its place; `reason` then
    /// says why `manifest.current` itself was unusable.
    Verified {
        manifest: CdcManifest,
        adopted_tmp_seq: Option<u64>,
        reason: Option<String>,
    },
    /// Neither `manifest.current` nor any `manifest.*.tmp` decoded. The caller must reconstruct
    /// the state (see `CdcLog::open`'s segment-scan rebuild) instead of assuming empty history:
    /// returning an empty manifest here is what used to make the orphan sweep delete every
    /// `.clog` file on disk.
    Unusable { reason: String },
}

/// Load `cdc/manifest.current`, falling back to a verifying `manifest.*.tmp`.
///
/// Ordering is load-bearing: `manifest.current` is read and CRC-verified **before** any leftover
/// `manifest.*.tmp` is deleted. Pre-fix the sweep ran first, so by the time a corrupt
/// `manifest.current` was decoded its only alternative copy had already been destroyed and
/// recovery was impossible. Leftover `.tmp` files are swept only once a verified manifest is in
/// hand, at which point they are genuinely redundant.
///
/// A `manifest.*.tmp` adopted here is promoted to `manifest.current` through
/// [`write_manifest_atomic`] so the next open is clean.
pub fn load_manifest(cdc_dir: &Path) -> Result<ManifestLoad> {
    let current_path = cdc_dir.join(MANIFEST_CURRENT_FILE);
    // A read failure that is not `NotFound` (EIO, EACCES) stays fatal: see `CdcLog::open`.
    let reason = match std::fs::read(&current_path) {
        Ok(bytes) => match CdcManifest::decode(&bytes, &current_path) {
            Ok(manifest) => {
                sweep_tmp_manifests(cdc_dir);
                return Ok(ManifestLoad::Verified {
                    manifest,
                    adopted_tmp_seq: None,
                    reason: None,
                });
            }
            Err(err) => format!("{MANIFEST_CURRENT_FILE} failed to decode ({err})"),
        },
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            format!("{MANIFEST_CURRENT_FILE} is absent")
        }
        Err(err) => return Err(err.into()),
    };

    // Newest candidate first: a higher filename `seq` was written later.
    for (seq, path) in tmp_manifest_candidates(cdc_dir)? {
        let Ok(bytes) = std::fs::read(&path) else {
            continue;
        };
        // The encoding is CRC32C-checksummed, so a clean decode *is* verification.
        let Ok(mut manifest) = CdcManifest::decode(&bytes, &path) else {
            continue;
        };
        // A temporary manifest may include a failed create, DROP or ack. Only
        // salvage its segment index. Never revive a superseded generation.
        manifest.slots.clear();
        manifest.pending_gap = true;
        write_manifest_atomic(cdc_dir, &mut manifest)?;
        sweep_tmp_manifests(cdc_dir);
        return Ok(ManifestLoad::Verified {
            manifest,
            adopted_tmp_seq: Some(seq),
            reason: Some(reason),
        });
    }

    Ok(ManifestLoad::Unusable { reason })
}

/// Every `manifest.<seq>.tmp` in `cdc_dir`, highest `seq` first.
fn tmp_manifest_candidates(cdc_dir: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let mut out: Vec<(u64, PathBuf)> = Vec::new();
    let entries = match std::fs::read_dir(cdc_dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(out),
        Err(err) => return Err(err.into()),
    };
    for entry in entries {
        let entry = entry?;
        if let Some(seq) = entry
            .file_name()
            .to_str()
            .and_then(parse_tmp_manifest_filename)
        {
            out.push((seq, entry.path()));
        }
    }
    out.sort_unstable_by_key(|candidate| std::cmp::Reverse(candidate.0));
    Ok(out)
}

fn parse_tmp_manifest_filename(name: &str) -> Option<u64> {
    name.strip_prefix("manifest.")?
        .strip_suffix(".tmp")?
        .parse::<u64>()
        .ok()
}

/// Delete leftover `manifest.*.tmp` files. Only ever called with a verified manifest in hand.
fn sweep_tmp_manifests(cdc_dir: &Path) {
    let Ok(entries) = std::fs::read_dir(cdc_dir) else {
        return;
    };
    for entry in entries.flatten() {
        if let Some(s) = entry.file_name().to_str()
            && s.starts_with("manifest.")
            && s.ends_with(".tmp")
        {
            let _ = std::fs::remove_file(entry.path());
        }
    }
}

pub fn sync_dir(dir: &Path) -> Result<()> {
    let dir_file = File::open(dir)?;
    dir_file.sync_all()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Assemble a manifest with an attacker-chosen body and a *correct* CRC, so the crafted
    /// counts reach the allocations behind the checksum gate.
    fn crafted_manifest(body: &[u8]) -> Vec<u8> {
        let mut out = Vec::new();
        out.extend_from_slice(&MANIFEST_MAGIC);
        out.extend_from_slice(&MANIFEST_FORMAT_VERSION.to_le_bytes());
        out.extend_from_slice(&crc32c(body).to_le_bytes());
        out.extend_from_slice(body);
        out
    }

    /// The fixed header fields every manifest body starts with (including empty per-table floor lists).
    fn manifest_body_prefix() -> Vec<u8> {
        let mut body = Vec::new();
        for v in [1u64, 1, 0, 0, 0, 0, 2, 0] {
            body.extend_from_slice(&v.to_le_bytes());
        }
        body.push(0); // pending_gap
        body.extend_from_slice(&0u32.to_le_bytes()); // table_complete_from count
        body.extend_from_slice(&0u32.to_le_bytes()); // table_min_available count
        body
    }

    /// Regression for F-011: `seg_count`, `slot_count` and a slot's table-filter count were read
    /// straight off disk and used to size allocations before any check that the remaining bytes
    /// could hold that many elements. A `u32::MAX` segment count requested ~190 GiB and aborted
    /// the process instead of reporting corruption.
    #[test]
    fn manifest_counts_are_bounded_by_the_remaining_bytes_before_allocating() {
        let path = std::path::Path::new("crafted/manifest.current");

        // seg_count
        let mut body = manifest_body_prefix();
        body.extend_from_slice(&u32::MAX.to_le_bytes());
        match CdcManifest::decode(&crafted_manifest(&body), path) {
            Err(Error::CdcCorrupt { reason, .. }) => {
                assert!(reason.contains("segment count 4294967295"), "{reason}");
                assert!(reason.contains("0 bytes remaining"), "{reason}");
            }
            other => panic!("expected a bounded segment count error, got {other:?}"),
        }

        // slot_count, with zero segments so the slot count is what is reached.
        let mut body = manifest_body_prefix();
        body.extend_from_slice(&0u32.to_le_bytes());
        body.extend_from_slice(&u32::MAX.to_le_bytes());
        match CdcManifest::decode(&crafted_manifest(&body), path) {
            Err(Error::CdcCorrupt { reason, .. }) => {
                assert!(reason.contains("slot count 4294967295"), "{reason}");
            }
            other => panic!("expected a bounded slot count error, got {other:?}"),
        }

        // One real slot whose table filter claims u32::MAX entries.
        let mut body = manifest_body_prefix();
        body.extend_from_slice(&0u32.to_le_bytes()); // seg_count
        body.extend_from_slice(&1u32.to_le_bytes()); // slot_count
        encode_str("s", &mut body);
        body.extend_from_slice(&7u64.to_le_bytes()); // acked_commit_ts
        body.extend_from_slice(&1u64.to_le_bytes());
        body.push(0);
        body.push(1);
        body.extend_from_slice(&u32::MAX.to_le_bytes());
        match CdcManifest::decode(&crafted_manifest(&body), path) {
            Err(Error::CdcCorrupt { reason, .. }) => {
                assert!(reason.contains("table filter count 4294967295"), "{reason}");
            }
            other => panic!("expected a bounded table filter error, got {other:?}"),
        }
    }

    /// Regression for F-033: `decode` reported `offset: 0` for *every* corruption. The `corrupt`
    /// closure captured `cur` and computed `bytes.len() - cur.len()` from it, but edition-2021
    /// precise capture froze the pointee at the closure's definition, so the subtraction always
    /// evaluated against the full slice and yielded 0 no matter how far decoding had progressed.
    ///
    /// Every expected offset below is derived from the documented wire layout by hand -- never
    /// from `decode` itself -- and the layout is pinned by the length assertion first.
    #[test]
    fn decode_reports_the_real_byte_offset_of_the_corruption() {
        let path = std::path::Path::new("crafted/manifest.current");

        let mut m = CdcManifest::initial();
        m.seq = 1;
        m.next_seg_id = 2;
        m.segments.push(CdcSegmentMeta {
            seg_id: 1,
            min_commit_ts: 1,
            max_commit_ts: 9,
            min_wall_time_ms: 1000,
            max_wall_time_ms: 9000,
            data_end_offset: 64,
            byte_len: 100,
            frame_count: 9,
            sealed: true,
            table_bytes: Vec::new(),
        });
        m.next_generation = 2;
        m.slots.push(CdcSlot {
            generation: 1,
            bootstrap_pending: false,
            view_epoch: None,
            expired_at: None,
            definition: Vec::new(),
            schemas: vec![],
            name: "s".into(),
            acked_commit_ts: 4,
            subscription: CdcSubscription::AllTables,
        });
        let good = m.encode();

        // Layout, by hand: 12-byte header (magic 4 + version 4 + crc 4), then the body --
        // 8 * u64 + pending_gap (65) + 2 empty per-table list counts (8) = 73, seg_count (4),
        // one 65-byte segment (7 * 8 + 4 + 1 + 4), slot_count (4), then one slot: a length-prefixed
        // one-character name (4 + 1), acked_commit_ts (8), generation (8), pending flag (1) and scope tag (1).
        const HEADER: usize = 12;
        const SEG_COUNT_AT: usize = HEADER + 73;
        const SEGMENT_AT: usize = SEG_COUNT_AT + 4;
        const SEALED_AT: usize = SEGMENT_AT + 7 * 8 + 4;
        const SLOT_COUNT_AT: usize = SEGMENT_AT + MIN_ENCODED_SEGMENT_META_LEN;
        const SLOT_AT: usize = SLOT_COUNT_AT + 4;
        const HAS_FILTER_AT: usize = SLOT_AT + 4 + 1 + 8 + 8 + 1;
        assert_eq!(good.len(), HAS_FILTER_AT + 1, "wire layout moved");
        assert_eq!((SEG_COUNT_AT, SEALED_AT, HAS_FILTER_AT), (85, 149, 180));
        assert_eq!(good[SEALED_AT], 1, "the sealed flag is not where expected");
        // Decoding the pristine image must succeed, so each case below isolates one corruption.
        assert_eq!(CdcManifest::decode(&good, path).unwrap(), m);

        // Re-stamp the CRC so each crafted body passes the checksum gate and reaches the
        // structural check whose offset is under test.
        let restamp = |body: Vec<u8>| crafted_manifest(&body);

        // (1) A bad `sealed` flag inside the only segment: byte 117.
        let mut body = good[HEADER..].to_vec();
        body[SEALED_AT - HEADER] = 7;
        match CdcManifest::decode(&restamp(body), path) {
            Err(Error::CdcCorrupt { offset, reason, .. }) => {
                assert!(reason.contains("invalid sealed flag 7"), "{reason}");
                assert_eq!(offset, SEALED_AT as u64, "{reason}");
            }
            other => panic!("expected a sealed-flag error, got {other:?}"),
        }

        // (2) A bad `has_filter` tag on the only slot: byte 144.
        let mut body = good[HEADER..].to_vec();
        body[HAS_FILTER_AT - HEADER] = 9;
        match CdcManifest::decode(&restamp(body), path) {
            Err(Error::CdcCorrupt { offset, reason, .. }) => {
                assert!(reason.contains("invalid subscription tag 9"), "{reason}");
                assert_eq!(offset, HAS_FILTER_AT as u64, "{reason}");
            }
            other => panic!("expected a table_filter tag error, got {other:?}"),
        }

        // (3) Truncated so the slot's `has_filter` tag is missing. The slot-count bound still
        // passes (22 bytes remain and `MIN_ENCODED_SLOT_LEN` is 22), so the failing read is the
        // tag itself, starting at byte 144.
        let truncated = restamp(good[HEADER..HAS_FILTER_AT].to_vec());
        assert_eq!(truncated.len(), HAS_FILTER_AT);
        match CdcManifest::decode(&truncated, path) {
            Err(Error::CdcCorrupt { offset, reason, .. }) => {
                assert!(reason.contains("unexpected EOF"), "{reason}");
                assert_eq!(offset, HAS_FILTER_AT as u64, "{reason}");
            }
            other => panic!("expected a truncation error, got {other:?}"),
        }

        // (4) Trailing bytes: the first unconsumed byte sits exactly at the valid length.
        let mut body = good[HEADER..].to_vec();
        body.extend_from_slice(&[0xAA; 3]);
        match CdcManifest::decode(&restamp(body), path) {
            Err(Error::CdcCorrupt { offset, reason, .. }) => {
                assert!(reason.contains("3 trailing bytes"), "{reason}");
                assert_eq!(offset, good.len() as u64, "{reason}");
            }
            other => panic!("expected a trailing-bytes error, got {other:?}"),
        }

        // (5) An over-large segment count: the offending field starts right after the fixed
        // header fields, at byte 44.
        let mut body = good[HEADER..].to_vec();
        body[SEG_COUNT_AT - HEADER..SEG_COUNT_AT - HEADER + 4]
            .copy_from_slice(&u32::MAX.to_le_bytes());
        match CdcManifest::decode(&restamp(body), path) {
            Err(Error::CdcCorrupt { offset, reason, .. }) => {
                assert!(reason.contains("segment count 4294967295"), "{reason}");
                assert_eq!(offset, SEG_COUNT_AT as u64, "{reason}");
            }
            other => panic!("expected a bounded segment count error, got {other:?}"),
        }

        // (6) A CRC mismatch is attributed to the start of the CRC-covered body, byte 12 -- and
        // bad magic still (correctly) reports byte 0, which is why "non-zero" alone is not the
        // property under test.
        let mut bad_crc = good.clone();
        bad_crc[SEALED_AT] = 7;
        match CdcManifest::decode(&bad_crc, path) {
            Err(Error::CdcCorrupt { offset, reason, .. }) => {
                assert!(reason.contains("CRC32C mismatch"), "{reason}");
                assert_eq!(offset, HEADER as u64, "{reason}");
            }
            other => panic!("expected a CRC error, got {other:?}"),
        }
        let mut bad_magic = good.clone();
        bad_magic[0] ^= 0xFF;
        match CdcManifest::decode(&bad_magic, path) {
            Err(Error::CdcCorrupt { offset, reason, .. }) => {
                assert!(reason.contains("invalid manifest magic"), "{reason}");
                assert_eq!(offset, 0);
            }
            other => panic!("expected a magic error, got {other:?}"),
        }
    }

    /// The bounds above must not reject a legitimate manifest: both per-element sizes are true
    /// lower bounds, so a real round trip still decodes.
    #[test]
    fn bounding_the_counts_does_not_reject_a_real_manifest() {
        let mut m = CdcManifest::initial();
        m.segments.push(CdcSegmentMeta {
            seg_id: 1,
            min_commit_ts: 1,
            max_commit_ts: 9,
            min_wall_time_ms: 1000,
            max_wall_time_ms: 9000,
            data_end_offset: 64,
            byte_len: 100,
            frame_count: 9,
            sealed: true,
            table_bytes: vec![(TableId(1), 50)],
        });
        m.next_generation = 2;
        m.slots.push(CdcSlot {
            generation: 1,
            bootstrap_pending: false,
            view_epoch: None,
            expired_at: None,
            definition: Vec::new(),
            schemas: vec![],
            name: "s".into(),
            acked_commit_ts: 4,
            subscription: CdcSubscription::Tables(vec![CdcTableSubscription {
                table_id: crate::TableId(1),
                predicate: Some("id > 0".into()),
            }]),
        });
        m.slots[0].schemas.push(TableSchema {
            table_id: crate::TableId(1),
            name: "orders".into(),
            version: 1,
            columns: vec![crate::ColumnDef::new("id", crate::DataType::Int64, false)],
        });
        let encoded = m.encode();
        let back = CdcManifest::decode(&encoded, std::path::Path::new("m")).unwrap();
        assert_eq!(back.segments.len(), 1);
        assert_eq!(back.slots, m.slots);
    }

    #[test]
    fn manifest_atomic_write_and_orphan_tmp_cleanup() {
        let dir = std::env::temp_dir().join(format!("fdb_manifest_test_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut m = CdcManifest::initial();
        m.next_seg_id = 3;
        m.flushed_commit_ts = 42;
        m.min_available_commit_ts = 10;
        m.segments.push(CdcSegmentMeta {
            seg_id: 2,
            min_commit_ts: 10,
            max_commit_ts: 42,
            min_wall_time_ms: 10_000,
            max_wall_time_ms: 42_000,
            data_end_offset: 1234,
            byte_len: 1500,
            frame_count: 33,
            sealed: true,
            table_bytes: vec![(TableId(1), 1000)],
        });
        m.next_generation = 2;
        m.slots.push(CdcSlot {
            generation: 1,
            bootstrap_pending: false,
            view_epoch: None,
            expired_at: None,
            definition: Vec::new(),
            schemas: vec![],
            name: "downstream".into(),
            acked_commit_ts: 25,
            subscription: CdcSubscription::AllTables,
        });

        write_manifest_atomic(&dir, &mut m).unwrap();
        // Plant torn temp manifest simulating Crash Case C5
        let torn = dir.join("manifest.999.tmp");
        std::fs::write(&torn, b"partial_garbage").unwrap();

        let loaded = load_manifest(&dir).unwrap();
        assert_eq!(
            loaded,
            ManifestLoad::Verified {
                manifest: m,
                adopted_tmp_seq: None,
                reason: None,
            }
        );
        assert!(!torn.exists(), "torn .tmp manifest must be swept on load");

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// F-006: `manifest.current` must be read and verified *before* the `.tmp` sweep, and a
    /// corrupt (or absent) one must fall back to the newest `manifest.*.tmp` that decodes.
    /// Pre-fix the sweep destroyed every candidate before `manifest.current` was even read.
    #[test]
    fn corrupt_manifest_current_adopts_the_newest_verifying_tmp_and_promotes_it() {
        let dir = std::env::temp_dir().join(format!("fdb_manifest_tmp_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        // An empty `cdc/` has no usable manifest at all; the caller decides what that means.
        match load_manifest(&dir).unwrap() {
            ManifestLoad::Unusable { reason } => assert!(reason.contains("absent"), "{reason}"),
            other => panic!("expected Unusable for an empty cdc dir, got {other:?}"),
        }

        let mut stale = CdcManifest::initial();
        stale.next_seg_id = 4;
        stale.flushed_commit_ts = 11;
        let mut newest = CdcManifest::initial();
        newest.next_seg_id = 9;
        newest.flushed_commit_ts = 77;
        newest.segments.push(CdcSegmentMeta {
            seg_id: 8,
            min_commit_ts: 60,
            max_commit_ts: 77,
            min_wall_time_ms: 60_000,
            max_wall_time_ms: 77_000,
            data_end_offset: 900,
            byte_len: 900,
            frame_count: 5,
            sealed: false,
            table_bytes: vec![(TableId(1), 500)],
        });

        // A valid `manifest.current` that we then corrupt inside the CRC-covered body.
        let mut live = newest.clone();
        write_manifest_atomic(&dir, &mut live).unwrap();
        let current_path = dir.join(MANIFEST_CURRENT_FILE);
        let mut bytes = std::fs::read(&current_path).unwrap();
        bytes[12] ^= 0xFF;
        std::fs::write(&current_path, &bytes).unwrap();
        assert!(CdcManifest::decode(&bytes, &current_path).is_err());

        // Candidates: garbage at the highest seq, then the newest valid one, then a stale one.
        std::fs::write(dir.join("manifest.90.tmp"), b"not a manifest at all").unwrap();
        std::fs::write(dir.join("manifest.70.tmp"), newest.encode()).unwrap();
        std::fs::write(dir.join("manifest.30.tmp"), stale.encode()).unwrap();

        let loaded = load_manifest(&dir).unwrap();
        let ManifestLoad::Verified {
            manifest,
            adopted_tmp_seq,
            reason,
        } = loaded
        else {
            panic!("a verifying .tmp must be adopted");
        };
        assert_eq!(adopted_tmp_seq, Some(70), "the newest valid .tmp must win");
        assert!(reason.unwrap().contains("failed to decode"));
        assert_eq!(manifest.next_seg_id, newest.next_seg_id);
        assert_eq!(manifest.flushed_commit_ts, newest.flushed_commit_ts);
        assert_eq!(manifest.segments, newest.segments);

        // The adopted copy was promoted, so a second load is clean and the candidates are gone.
        let promoted = std::fs::read(&current_path).unwrap();
        let decoded = CdcManifest::decode(&promoted, &current_path).unwrap();
        assert_eq!(decoded.segments, newest.segments);
        assert_eq!(decoded.next_seg_id, newest.next_seg_id);
        for name in ["manifest.90.tmp", "manifest.70.tmp", "manifest.30.tmp"] {
            assert!(
                !dir.join(name).exists(),
                "{name} must be swept once a verified manifest exists"
            );
        }
        match load_manifest(&dir).unwrap() {
            ManifestLoad::Verified {
                adopted_tmp_seq, ..
            } => assert_eq!(adopted_tmp_seq, None),
            other => panic!("the promoted manifest must load cleanly, got {other:?}"),
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A corrupt `manifest.current` with no adoptable `.tmp` must report `Unusable` (so the
    /// caller can rebuild from the segments) rather than an error or empty state.
    #[test]
    fn corrupt_manifest_current_without_any_tmp_is_unusable_not_empty() {
        let dir = std::env::temp_dir().join(format!("fdb_manifest_norec_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut m = CdcManifest::initial();
        m.next_seg_id = 2;
        write_manifest_atomic(&dir, &mut m).unwrap();
        let current_path = dir.join(MANIFEST_CURRENT_FILE);
        let mut bytes = std::fs::read(&current_path).unwrap();
        bytes[14] ^= 0x01;
        std::fs::write(&current_path, &bytes).unwrap();

        match load_manifest(&dir).unwrap() {
            ManifestLoad::Unusable { reason } => {
                assert!(reason.contains("failed to decode"), "{reason}")
            }
            other => panic!("expected Unusable, got {other:?}"),
        }

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Every tag and length in a slot record is validated, and text lengths are checked against
    /// their limit before anything is allocated for them.
    #[test]
    fn decode_rejects_malformed_slot_records() {
        let path = std::path::Path::new("crafted/manifest.current");
        let schema = TableSchema {
            table_id: crate::TableId(1),
            version: 1,
            name: "t".into(),
            columns: vec![crate::ColumnDef::new("v", crate::DataType::Int64, false)],
        };
        let slot = |name: &[u8], generation: u64, pending: u8, tail: &[u8]| {
            let mut body = manifest_body_prefix();
            body.extend_from_slice(&0u32.to_le_bytes());
            body.extend_from_slice(&1u32.to_le_bytes());
            body.extend_from_slice(&(name.len() as u32).to_le_bytes());
            body.extend_from_slice(name);
            body.extend_from_slice(&7u64.to_le_bytes());
            body.extend_from_slice(&generation.to_le_bytes());
            body.push(pending);
            body.extend_from_slice(tail);
            CdcManifest::decode(&crafted_manifest(&body), path)
        };
        let table = |predicate: &[u8]| {
            let mut tail = vec![1];
            tail.extend_from_slice(&1u32.to_le_bytes());
            schema.encode(&mut tail);
            tail.extend_from_slice(predicate);
            tail
        };
        let text = |sql: &[u8]| {
            let mut out = vec![1];
            out.extend_from_slice(&(sql.len() as u32).to_le_bytes());
            out.extend_from_slice(sql);
            out
        };
        // The prefix declares next_generation = 2, so 1 is the only valid generation.
        slot(b"s", 1, 0, &[0]).unwrap();
        slot(&[b'n'; MAX_SLOT_NAME_LEN], 1, 1, &[0]).unwrap();
        let ok = slot(b"s", 1, 0, &table(&text(b"v = 1"))).unwrap();
        assert_eq!(ok.slots[0].schemas, std::slice::from_ref(&schema));

        let long_name = vec![b'n'; MAX_SLOT_NAME_LEN + 1];
        let long_sql = text(&vec![b' '; MAX_PREDICATE_LEN + 1]);
        let mut empty_scope = vec![1];
        empty_scope.extend_from_slice(&0u32.to_le_bytes());
        for (result, want) in [
            (slot(b"", 1, 0, &[0]), "slot metadata"),
            (slot(&long_name, 1, 0, &[0]), "exceeds the 1024 byte limit"),
            (slot(b"s", 0, 0, &[0]), "slot metadata"),
            (slot(b"s", 2, 0, &[0]), "slot metadata"),
            (slot(b"s", 1, 2, &[0]), "slot metadata"),
            (slot(b"s", 1, 0, &[3]), "invalid subscription tag 3"),
            (slot(b"s", 1, 0, &empty_scope), "table filter count 0"),
            (slot(b"s", 1, 0, &table(&[2])), "invalid predicate tag"),
            (slot(b"s", 1, 0, &table(&text(b" "))), "predicate length"),
            (
                slot(b"s", 1, 0, &table(&long_sql)),
                "exceeds the 1048576 byte limit",
            ),
        ] {
            match result {
                Err(Error::CdcCorrupt { reason, offset, .. }) => {
                    assert!(reason.contains(want), "{reason}, expected {want}");
                    assert!(offset > 0, "{reason}");
                }
                other => panic!("expected {want}, got {other:?}"),
            }
        }
    }

    /// A view slot carries its epoch, expiry, definition, output schema and predicate.
    #[test]
    fn decode_rejects_malformed_view_slots() {
        use crate::page::meta::{ViewCatalogEntry, ViewRefreshMode, ViewTableBinding};
        let path = std::path::Path::new("crafted/manifest.current");
        let entry = ViewCatalogEntry {
            view_id: crate::ViewId(4),
            name: "v".into(),
            sql_definition: "SELECT x FROM t".into(),
            refresh_mode: ViewRefreshMode::Sync,
            source_table_ids: vec![crate::TableId(1)],
            created_at_commit_ts: 3,
            output_names: vec!["x".into()],
            source_view_ids: vec![],
            table_bindings: vec![ViewTableBinding {
                table_id: crate::TableId(1),
                schema_version: 1,
                visible_columns: 1,
            }],
            function_ids: vec![],
        };
        let mut definition = Vec::new();
        entry.encode(&mut definition);
        let schema = TableSchema {
            table_id: crate::TableId(4),
            version: 1,
            name: "v".into(),
            columns: vec![crate::ColumnDef::new("x", crate::DataType::Int64, true)],
        };
        let good = CdcSlot {
            name: "s".into(),
            acked_commit_ts: 7,
            generation: 2,
            bootstrap_pending: false,
            subscription: CdcSubscription::View {
                view_id: crate::ViewId(4),
                predicate: Some("x > 1".into()),
            },
            view_epoch: Some(1),
            expired_at: Some(9),
            definition,
            schemas: vec![schema],
        };
        let decode = |change: &dyn Fn(&mut CdcSlot)| {
            let mut slot = good.clone();
            change(&mut slot);
            let mut m = CdcManifest::initial();
            m.next_generation = 3;
            m.slots.push(slot);
            CdcManifest::decode(&m.encode(), path).map(|m| m.slots)
        };
        assert_eq!(decode(&|_| {}).unwrap(), std::slice::from_ref(&good));
        assert!(decode(&|s| s.view_epoch = Some(2)).is_ok());
        assert!(decode(&|s| s.expired_at = None).is_ok());
        type Change = &'static dyn Fn(&mut CdcSlot);
        let bad: [(&str, Change); 10] = [
            ("no epoch", &|s| s.view_epoch = Some(0)),
            ("an epoch of a later slot", &|s| s.view_epoch = Some(3)),
            ("nothing expired", &|s| s.expired_at = Some(8)),
            ("another table", &|s| {
                s.schemas[0].table_id = crate::TableId(5)
            }),
            ("another version", &|s| s.schemas[0].version = 2),
            ("another name", &|s| s.schemas[0].name = "w".into()),
            ("another column", &|s| {
                s.schemas[0].columns[0].name = "y".into()
            }),
            ("no columns", &|s| s.schemas[0].columns.clear()),
            ("a blank predicate", &|s| {
                s.subscription = CdcSubscription::View {
                    view_id: crate::ViewId(4),
                    predicate: Some(" ".into()),
                }
            }),
            ("a cut definition", &|s| {
                s.definition.pop();
            }),
        ];
        for (what, change) in bad {
            assert!(
                matches!(decode(change), Err(Error::CdcCorrupt { .. })),
                "{what}"
            );
        }
        // Cut anywhere, with a correct checksum, it is rejected without a panic.
        let mut m = CdcManifest::initial();
        m.next_generation = 3;
        m.slots.push(good);
        let bytes = m.encode();
        let start = bytes.len() - 4;
        for n in 0..start {
            let mut cut = bytes[..n].to_vec();
            cut.extend(crc32c(&cut).to_le_bytes());
            assert!(CdcManifest::decode(&cut, path).is_err(), "{n}");
        }
    }
}
