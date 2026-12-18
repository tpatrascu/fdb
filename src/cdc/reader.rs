//! Sequential and blocking-tail reader over the logical Z-set CDC log or live materialized
//! view delta stream (`CdcReader`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crate::cdc::codec::{unpack_frame_entries, unpack_frame_entries_admitted};
use crate::cdc::log::CdcLog;
use crate::cdc::segment::{RawFrameHeader, SegmentReader, segment_filename};
use crate::cdc::{CdcBatch, CdcDdlEvent, CdcEntry};
use crate::dbsp::view::ViewCdcSubscription;
use crate::error::{Error, Result};
use crate::exec::spill::{
    MemoryManager, MemoryReservation, ReservationKind, exec_batch_memory_bytes,
};
use crate::types::TableId;

/// A decoded [`CdcBatch`] paired with the exact [`MemoryReservation`] covering its delta buffers.
///
/// Field declaration order ensures `batch` drops before `reservation`, so backing Arrow buffers
/// are freed before their budget is returned to [`MemoryManager`].
pub(crate) struct AdmittedCdcBatch {
    pub(crate) batch: CdcBatch,
    pub(crate) reservation: MemoryReservation,
}

/// Outcome of reading and admitting the next CDC frame under a bounded [`MemoryManager`].
pub(crate) enum AdmittedReadOutcome {
    /// Decoded and admitted frame; reader position has advanced past `commit_ts`.
    Batch(AdmittedCdcBatch),
    /// Caught up to the live head of the log.
    Empty,
    /// Temporary memory pressure prevented admitting this frame; reader position is unchanged.
    TemporaryPressure { needed: usize, observed_used: usize },
    /// Frame's own decode/materialization requirement exceeds the manager's hard limit;
    /// reader position is unchanged.
    PermanentlyOversized { needed: usize, limit: usize },
}

enum CdcReaderInner {
    Log(LogCdcReader),
    View(ViewCdcSubscription),
}

/// Cursor reading committed Z-set batches in strict `commit_ts` order from either a [`CdcLog`]
/// (base tables / DDL) or a live materialized view (`open_view_cdc_reader`).
pub struct CdcReader {
    inner: CdcReaderInner,
}

impl CdcReader {
    pub(crate) fn new(
        log: Arc<CdcLog>,
        from_commit_ts: u64,
        slot_name: Option<String>,
        table_filter: Option<Vec<TableId>>,
    ) -> Result<Self> {
        Ok(Self {
            inner: CdcReaderInner::Log(LogCdcReader::new(
                log,
                from_commit_ts,
                slot_name,
                table_filter,
            )?),
        })
    }

    pub(crate) fn from_view_subscription(sub: ViewCdcSubscription) -> Self {
        Self {
            inner: CdcReaderInner::View(sub),
        }
    }

    /// Returns the highest `commit_ts` returned (or skipped) so far (`0` before reading commit 1).
    #[inline]
    pub fn position(&self) -> u64 {
        match &self.inner {
            CdcReaderInner::Log(r) => r.position(),
            CdcReaderInner::View(v) => v.position(),
        }
    }

    /// Non-blocking read of the next committed [`CdcBatch`].
    /// Returns `Ok(None)` when caught up to the live head of the stream.
    pub fn next_batch(&mut self) -> Result<Option<CdcBatch>> {
        match &mut self.inner {
            CdcReaderInner::Log(r) => r.next_batch(),
            CdcReaderInner::View(v) => v.next_batch(),
        }
    }

    /// Blocking tail: waits until the next matching [`CdcBatch`] arrives, `timeout` expires, or
    /// the owning `Database` / materialized view is closed/dropped.
    pub fn next_batch_blocking(&mut self, timeout: Option<Duration>) -> Result<Option<CdcBatch>> {
        match &mut self.inner {
            CdcReaderInner::Log(r) => r.next_batch_blocking(timeout),
            CdcReaderInner::View(v) => v.next_batch_blocking(timeout),
        }
    }

    /// Advance the reader's internal cursor past empty/filtered commits already verified absent
    /// from the CDC log (used by `AsyncViewWorker`).
    pub(crate) fn advance_past_empty(&mut self, commit_ts: u64) {
        if let CdcReaderInner::Log(r) = &mut self.inner {
            r.next_commit_ts = r.next_commit_ts.max(commit_ts.saturating_add(1));
        }
    }

    /// Rewind a log-backed reader so subsequent reads replay starting at `next_commit_ts`.
    pub(crate) fn rewind_to(&mut self, next_commit_ts: u64) {
        if let CdcReaderInner::Log(r) = &mut self.inner {
            r.rewind_to(next_commit_ts);
        }
    }

    /// Read and pre-admit the next matching [`CdcBatch`] under `memory` without advancing the
    /// cursor on admission refusal.
    pub(crate) fn next_batch_admitted(
        &mut self,
        memory: &Arc<MemoryManager>,
    ) -> Result<AdmittedReadOutcome> {
        self.next_batch_through(memory, u64::MAX)
    }

    /// Check the cut before reading the body, even when skipping unrelated commits.
    pub(crate) fn next_batch_through(
        &mut self,
        memory: &Arc<MemoryManager>,
        through: u64,
    ) -> Result<AdmittedReadOutcome> {
        match &mut self.inner {
            CdcReaderInner::Log(r) => r.next_batch_admitted(memory, through),
            CdcReaderInner::View(_) => Err(Error::Unsupported(
                "next_batch_admitted is only supported for log-backed CdcReader".into(),
            )),
        }
    }
}

struct LogCdcReader {
    log: Arc<CdcLog>,
    next_commit_ts: u64,
    slot_name: Option<String>,
    table_filter: Option<HashSet<TableId>>,
    current_seg: Option<SegmentReader>,
    /// Local schema column names discovered from `CreateTable`/`AddColumn` DDL events in the stream
    /// (ensures readable column names even if a table was subsequently dropped before reopen).
    local_col_names: HashMap<TableId, Vec<String>>,
    /// Highest `commit_ts` whose DDL events were already applied to `local_col_names` (guards
    /// against duplicating `AddColumn` names after a replay/rewind).
    last_ddl_commit_ts: u64,
}

impl LogCdcReader {
    fn new(
        log: Arc<CdcLog>,
        from_commit_ts: u64,
        slot_name: Option<String>,
        table_filter: Option<Vec<TableId>>,
    ) -> Result<Self> {
        let next_commit_ts = from_commit_ts.max(1);
        let min_avail = log.min_available_commit_ts();
        if min_avail > 0 && next_commit_ts < min_avail {
            return Err(Error::CdcSlotExpired {
                slot: slot_name.unwrap_or_else(|| "<adhoc>".to_string()),
                requested_ts: next_commit_ts,
                min_available_ts: min_avail,
            });
        }
        Ok(Self {
            log,
            next_commit_ts,
            slot_name,
            table_filter: table_filter.map(|v| v.into_iter().collect()),
            current_seg: None,
            local_col_names: HashMap::new(),
            last_ddl_commit_ts: 0,
        })
    }

    #[inline]
    fn position(&self) -> u64 {
        self.next_commit_ts.saturating_sub(1)
    }

    fn rewind_to(&mut self, next_commit_ts: u64) {
        self.next_commit_ts = next_commit_ts.max(1);
        self.current_seg = None;
    }

    fn observe_ddl_entries(&mut self, commit_ts: u64, entries: &[CdcEntry]) {
        if commit_ts <= self.last_ddl_commit_ts {
            return;
        }
        for entry in entries {
            if let CdcEntry::Ddl(ddl) = entry {
                match ddl {
                    CdcDdlEvent::CreateTable { table_id, schema } => {
                        self.local_col_names.insert(
                            *table_id,
                            schema.columns.iter().map(|c| c.name.clone()).collect(),
                        );
                    }
                    CdcDdlEvent::AddColumn {
                        table_id, column, ..
                    } => {
                        if let Some(names) = self.local_col_names.get_mut(table_id) {
                            names.push(column.name.clone());
                        }
                    }
                    CdcDdlEvent::DropTable { .. } => {}
                }
            }
        }
        self.last_ddl_commit_ts = commit_ts;
    }

    fn filter_entries(&self, entries: Vec<CdcEntry>) -> Vec<CdcEntry> {
        match &self.table_filter {
            None => entries,
            Some(filter) => entries
                .into_iter()
                .filter(|e| match e {
                    CdcEntry::ZSetDelta { table_id, .. } => filter.contains(table_id),
                    CdcEntry::Ddl(ddl) => filter.contains(&ddl.table_id()),
                    CdcEntry::ViewZSetDelta { .. } => false,
                })
                .collect(),
        }
    }

    fn next_batch_admitted(
        &mut self,
        memory: &Arc<MemoryManager>,
        through: u64,
    ) -> Result<AdmittedReadOutcome> {
        loop {
            let Some(hdr) = self.peek_next_frame_header()? else {
                return Ok(AdmittedReadOutcome::Empty);
            };
            if hdr.commit_ts > through {
                return Ok(AdmittedReadOutcome::Empty);
            }
            if hdr.commit_ts < self.next_commit_ts {
                if let Some(seg) = self.current_seg.as_mut() {
                    seg.skip_frame(&hdr);
                }
                continue;
            }

            let mut frame_res =
                memory.reserve_with_kind("async_view_cdc_decode", ReservationKind::ViewCdc, None);
            let mut peak_needed = hdr.payload_len;
            if let Err(err) = frame_res.try_grow(hdr.payload_len) {
                return match err {
                    Error::MemoryLimitExceeded { .. } => {
                        if peak_needed > memory.limit_bytes() {
                            Ok(AdmittedReadOutcome::PermanentlyOversized {
                                needed: peak_needed,
                                limit: memory.limit_bytes(),
                            })
                        } else {
                            Ok(AdmittedReadOutcome::TemporaryPressure {
                                needed: peak_needed,
                                observed_used: memory.used_bytes(),
                            })
                        }
                    }
                    other => Err(other),
                };
            }

            let frame = {
                let seg = self
                    .current_seg
                    .as_mut()
                    .expect("peek_next_frame_header leaves current_seg open");
                seg.read_frame_body(&hdr)?
            };

            let entries = match unpack_frame_entries_admitted(
                &frame.payload,
                self.table_filter.as_ref(),
                &mut frame_res,
                &mut peak_needed,
                |tid, _ver| {
                    self.local_col_names
                        .get(&tid)
                        .cloned()
                        .or_else(|| self.log.table_column_names(tid))
                },
            ) {
                Ok(entries) => entries,
                Err(Error::MemoryLimitExceeded { .. }) => {
                    // Restore segment position without advancing `next_commit_ts` so this frame
                    // can be replayed once memory pressure subsides.
                    if let Some(seg) = self.current_seg.as_mut() {
                        seg.set_pos(hdr.frame_offset);
                    }
                    drop(frame);
                    drop(frame_res);
                    return if peak_needed > memory.limit_bytes() {
                        Ok(AdmittedReadOutcome::PermanentlyOversized {
                            needed: peak_needed,
                            limit: memory.limit_bytes(),
                        })
                    } else {
                        Ok(AdmittedReadOutcome::TemporaryPressure {
                            needed: peak_needed,
                            observed_used: memory.used_bytes(),
                        })
                    };
                }
                Err(err) => {
                    if let Some(seg) = self.current_seg.as_mut() {
                        seg.set_pos(hdr.frame_offset);
                    }
                    return Err(err);
                }
            };

            let commit_ts = frame.commit_ts;
            let txn_id = frame.txn_id;
            // Free raw frame payload bytes before shrinking the decode reservation to the
            // retained Arrow delta footprint.
            drop(frame);

            self.observe_ddl_entries(commit_ts, &entries);
            let filtered = self.filter_entries(entries);
            self.next_commit_ts = commit_ts + 1;

            if filtered.is_empty() {
                drop(frame_res);
                continue;
            }

            let retained_bytes = filtered
                .iter()
                .map(|e| match e {
                    CdcEntry::ZSetDelta { delta, .. } => exec_batch_memory_bytes(delta),
                    CdcEntry::Ddl(_) | CdcEntry::ViewZSetDelta { .. } => 0,
                })
                .sum::<usize>()
                .saturating_add(filtered.capacity().saturating_mul(size_of::<CdcEntry>()));
            if frame_res.reserved() > retained_bytes {
                frame_res.shrink(frame_res.reserved() - retained_bytes);
            } else if retained_bytes > frame_res.reserved() {
                frame_res.try_grow(retained_bytes - frame_res.reserved())?;
            }
            return Ok(AdmittedReadOutcome::Batch(AdmittedCdcBatch {
                batch: CdcBatch {
                    commit_ts,
                    txn_id,
                    entries: filtered,
                },
                reservation: frame_res,
            }));
        }
    }

    fn next_batch(&mut self) -> Result<Option<CdcBatch>> {
        loop {
            let Some(frame) = self.next_raw_frame()? else {
                return Ok(None);
            };
            if frame.commit_ts < self.next_commit_ts {
                continue;
            }
            self.next_commit_ts = frame.commit_ts + 1;

            let entries = unpack_frame_entries(&frame.payload, |tid, _ver| {
                self.local_col_names
                    .get(&tid)
                    .cloned()
                    .or_else(|| self.log.table_column_names(tid))
            })?;

            self.observe_ddl_entries(frame.commit_ts, &entries);
            let filtered = self.filter_entries(entries);

            if filtered.is_empty() {
                continue;
            }

            return Ok(Some(CdcBatch {
                commit_ts: frame.commit_ts,
                txn_id: frame.txn_id,
                entries: filtered,
            }));
        }
    }

    fn next_batch_blocking(&mut self, timeout: Option<Duration>) -> Result<Option<CdcBatch>> {
        static NEVER_STOP: AtomicBool = AtomicBool::new(false);
        self.next_batch_blocking_until_stopped(timeout, &NEVER_STOP)
    }

    fn next_batch_blocking_until_stopped(
        &mut self,
        timeout: Option<Duration>,
        stop: &AtomicBool,
    ) -> Result<Option<CdcBatch>> {
        let deadline = timeout.map(|d| Instant::now() + d);
        loop {
            if stop.load(Ordering::Acquire) {
                return Ok(None);
            }
            let watermark_before = self.log.last_commit_ts();
            if let Some(batch) = self.next_batch()? {
                return Ok(Some(batch));
            }
            if self.log.is_closed() || stop.load(Ordering::Acquire) {
                return Ok(None);
            }
            let remaining = match deadline {
                None => None,
                Some(dl) => {
                    let now = Instant::now();
                    if now >= dl {
                        return Ok(None);
                    }
                    Some(dl - now)
                }
            };
            let woke = self
                .log
                .wait_for_commit_ts_or_stop(self.next_commit_ts, remaining, stop);
            if stop.load(Ordering::Acquire) {
                return Ok(None);
            }
            if !woke && self.log.is_closed() {
                return self.next_batch();
            }
            if !woke && deadline.is_some_and(|dl| Instant::now() >= dl) {
                return self.next_batch();
            }
            if woke {
                let watermark_after = self.log.last_commit_ts();
                if watermark_after == watermark_before && watermark_after >= self.next_commit_ts {
                    return Err(Error::CdcCorrupt {
                        path: self.log.cdc_dir().clone(),
                        offset: 0,
                        reason: format!(
                            "CDC log reports last_commit_ts {watermark_after} but delivers no \
                             frame at or after commit_ts {}: the watermark overstates the frames \
                             readable from the segments",
                            self.next_commit_ts
                        ),
                    });
                }
            }
        }
    }

    fn peek_next_frame_header(&mut self) -> Result<Option<RawFrameHeader>> {
        let mut drained_seg_id: Option<u64> = None;
        loop {
            let min_avail = self.log.min_available_commit_ts();
            if min_avail > 0 && self.next_commit_ts < min_avail {
                return Err(Error::CdcSlotExpired {
                    slot: self
                        .slot_name
                        .clone()
                        .unwrap_or_else(|| "<adhoc>".to_string()),
                    requested_ts: self.next_commit_ts,
                    min_available_ts: min_avail,
                });
            }

            if let Some(reader) = self.current_seg.as_mut() {
                let seg_id = reader.seg_id();
                if let Some(meta) = self.log.segment_meta(seg_id) {
                    reader.update_bounds(meta.sealed, meta.data_end_offset);
                    if let Some(hdr) = reader.peek_frame_header()? {
                        return Ok(Some(hdr));
                    }
                    if !meta.sealed {
                        return Ok(None);
                    }
                    drained_seg_id = Some(seg_id);
                    self.current_seg = None;
                } else {
                    self.current_seg = None;
                }
            }

            let Some(meta) = self
                .log
                .segment_for_commit_ts(self.next_commit_ts, self.slot_name.as_deref())?
            else {
                return Ok(None);
            };
            let path = self.log.cdc_dir().join(segment_filename(meta.seg_id));
            if drained_seg_id == Some(meta.seg_id) {
                return Err(Error::CdcCorrupt {
                    path,
                    offset: meta.data_end_offset,
                    reason: format!(
                        "CDC segment {} claims max_commit_ts {} but yields no frame at or after \
                         commit_ts {}: the manifest overstates the segment's readable frames",
                        meta.seg_id, meta.max_commit_ts, self.next_commit_ts
                    ),
                });
            }
            let mut reader =
                SegmentReader::open(path, meta.seg_id, meta.sealed, meta.data_end_offset)?;
            reader.seek_commit_ts(self.next_commit_ts)?;
            self.current_seg = Some(reader);
        }
    }

    fn next_raw_frame(&mut self) -> Result<Option<crate::cdc::segment::RawCdcFrame>> {
        let Some(hdr) = self.peek_next_frame_header()? else {
            return Ok(None);
        };
        let seg = self
            .current_seg
            .as_mut()
            .expect("peek_next_frame_header leaves current_seg open");
        seg.read_frame_body(&hdr).map(Some)
    }
}
