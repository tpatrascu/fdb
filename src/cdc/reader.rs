//! Sequential and blocking-tail reader over the logical Z-set CDC log or live materialized
//! view delta stream (`CdcReader`).

use super::{CdcReadEvent, CdcSlot, CdcSubscription, subscription::Predicates};
use crate::exec::spill::run_file::{batch_reservation_overhead, retain_shared_batch_reservation};
use crate::wal::manager::WalManager;
use std::sync::Weak;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crate::cdc::codec::{unpack_frame_entries, unpack_frame_entries_admitted};
use crate::cdc::log::{CdcLog, SlotHead};
use crate::cdc::segment::{RawFrameHeader, SegmentReader, segment_filename};
use crate::cdc::{CdcBatch, CdcDdlEvent, CdcEntry};
use crate::dbsp::usage::ViewUse;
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
    /// Keeps a view from expiring while somebody subscribes to it.
    _view_use: Option<ViewUse>,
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
            _view_use: None,
        })
    }

    pub(crate) fn from_view_subscription(sub: ViewCdcSubscription, one: ViewUse) -> Self {
        Self {
            inner: CdcReaderInner::View(sub),
            _view_use: Some(one),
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

    /// Payload length in the log of the frame last returned. Zero for a view subscription.
    pub(crate) fn last_frame_bytes(&self) -> u64 {
        match &self.inner {
            CdcReaderInner::Log(r) => r.frame_bytes as u64,
            CdcReaderInner::View(_) => 0,
        }
    }
}

struct LogCdcReader {
    log: Arc<CdcLog>,
    next_commit_ts: u64,
    slot_name: Option<String>,
    table_filter: Option<HashSet<TableId>>,
    current_seg: Option<SegmentReader>,
    frame_bytes: usize,
    decoded_blocks: usize,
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
        let table_filter: Option<HashSet<TableId>> = table_filter.map(|v| v.into_iter().collect());
        let min_avail = log.min_available_for_tables(table_filter.as_ref());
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
            table_filter,
            current_seg: None,
            frame_bytes: 0,
            decoded_blocks: 0,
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
                    CdcDdlEvent::CreateTable {
                        table_id, schema, ..
                    } => {
                        self.local_col_names.insert(
                            *table_id,
                            schema.columns.iter().map(|c| c.name.clone()).collect(),
                        );
                    }
                    CdcDdlEvent::AddColumn {
                        table_id, column, ..
                    } => {
                        if let Some(names) = self.local_col_names.get_mut(table_id)
                            && !names.contains(&column.name)
                        {
                            names.push(column.name.clone());
                        }
                    }
                    CdcDdlEvent::DropTable { .. } | CdcDdlEvent::RenameTable { .. } => {}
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
            let outcome = self.read_admitted_frame(memory, through)?;
            if let AdmittedReadOutcome::Batch(b) = &outcome {
                self.observe_ddl_entries(b.batch.commit_ts, &b.batch.entries);
                self.next_commit_ts = b.batch.commit_ts + 1;
                if b.batch.entries.is_empty() {
                    continue;
                }
            }
            return Ok(outcome);
        }
    }

    /// Read one complete frame, including a frame pruned to zero entries.
    /// The caller commits DDL and logical position after its own fallible work.
    fn read_admitted_frame(
        &mut self,
        memory: &Arc<MemoryManager>,
        through: u64,
    ) -> Result<AdmittedReadOutcome> {
        loop {
            let Some(hdr) = self.peek_next_frame_header(through)? else {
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

            self.frame_bytes = hdr.payload_len;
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

            self.decoded_blocks = 0;
            let entries = match unpack_frame_entries_admitted(
                &frame.payload,
                self.table_filter.as_ref(),
                &mut frame_res,
                &mut peak_needed,
                |tid, _ver| {
                    self.decoded_blocks += 1;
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

            let filtered = self.filter_entries(entries);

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
            } else if retained_bytes > frame_res.reserved()
                && let Err(e) = frame_res.try_grow(retained_bytes - frame_res.reserved())
            {
                self.rewind_to(self.next_commit_ts);
                return Err(e);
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

            let entries = unpack_frame_entries(&frame.payload, |tid, _ver| {
                self.local_col_names
                    .get(&tid)
                    .cloned()
                    .or_else(|| self.log.table_column_names(tid))
            })
            .inspect_err(|_| self.rewind_to(self.next_commit_ts))?;
            self.next_commit_ts = frame.commit_ts + 1;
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

    fn peek_next_frame_header(&mut self, through: u64) -> Result<Option<RawFrameHeader>> {
        let mut drained_seg_id: Option<u64> = None;
        loop {
            let min_avail = self
                .log
                .min_available_for_tables(self.table_filter.as_ref());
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

            let (seg_opt, skipped_through) = self.log.segment_for_commit_ts_filtered(
                self.next_commit_ts,
                self.slot_name.as_deref(),
                self.table_filter.as_ref(),
            )?;
            if skipped_through >= self.next_commit_ts {
                let capped = skipped_through.min(through);
                if capped >= self.next_commit_ts {
                    self.next_commit_ts = capped.saturating_add(1);
                }
            }
            let Some(meta) = seg_opt else {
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
        let Some(hdr) = self.peek_next_frame_header(u64::MAX)? else {
            return Ok(None);
        };
        let seg = self
            .current_seg
            .as_mut()
            .expect("peek_next_frame_header leaves current_seg open");
        seg.read_frame_body(&hdr).map(Some)
    }
}

/// Per-reader work counters. Byte counts exclude frame headers.
#[derive(Clone, Copy, Debug, Default)]
pub struct CdcSlotReaderStats {
    pub frames_examined: u64,
    pub payload_bytes: u64,
    pub blocks_decoded: u64,
    pub rows_decoded: u64,
    pub rows_selected: u64,
    pub identity_batches: u64,
    pub gathered_batches: u64,
    pub progress_events: u64,
    pub output_bytes: u64,
}

/// A generation-bound durable cursor. Only returned event boundaries can be acknowledged.
pub struct CdcSlotReader {
    log: Arc<CdcLog>,
    source: SlotSource,
    slot: CdcSlot,
    memory: Arc<MemoryManager>,
    predicates: Predicates,
    delivered: u64,
    stats: CdcSlotReaderStats,
    wal: Weak<WalManager>,
}

enum SlotSource {
    Base(Box<LogCdcReader>),
    View(Weak<super::view_log::Epoch>, super::view_log::Cursor),
}

impl CdcSlotReader {
    pub(crate) fn open(
        log: Arc<CdcLog>,
        memory: Arc<MemoryManager>,
        slot: CdcSlot,
        wal: Weak<WalManager>,
        view: Option<Arc<super::view_log::Epoch>>,
    ) -> Result<Self> {
        if slot.view_epoch.is_some() {
            // An expired view slot stays expired, whether or not it was ever completed.
            log.check_slot(&slot)?;
        }
        if view.as_ref().map(|v| v.id()) != slot.view_epoch {
            return Err(Error::CdcStaleGeneration(slot.name));
        }
        if slot.bootstrap_pending {
            return Err(Error::CdcBootstrapPending(slot.name));
        }
        let selected = match &slot.subscription {
            CdcSubscription::AllTables | CdcSubscription::View { .. } => None,
            CdcSubscription::Tables(tables) => Some(tables.iter().map(|t| t.table_id).collect()),
        };
        let predicates = crate::stack::preparing(&memory, || Predicates::compile(&slot))?;
        log.check_slot(&slot)?;
        let delivered = slot.acked_commit_ts;
        let source = if let Some(view) = view {
            SlotSource::View(Arc::downgrade(&view), super::view_log::Cursor::default())
        } else {
            let mut cursor = LogCdcReader::new(
                log.clone(),
                delivered + 1,
                Some(slot.name.clone()),
                selected,
            )?;
            for s in &slot.schemas {
                cursor.local_col_names.insert(
                    s.table_id,
                    s.columns.iter().map(|c| c.name.clone()).collect(),
                );
            }
            SlotSource::Base(Box::new(cursor))
        };
        Ok(Self {
            log,
            source,
            slot,
            memory,
            predicates,
            delivered,
            wal,
            stats: Default::default(),
        })
    }

    pub fn stats(&self) -> CdcSlotReaderStats {
        self.stats
    }
    pub fn generation(&self) -> u64 {
        self.slot.generation
    }
    /// The slot as it was when this reader was opened.
    pub(crate) fn slot(&self) -> &CdcSlot {
        &self.slot
    }
    pub fn position(&self) -> u64 {
        self.delivered
    }

    pub fn ack(&self, through_commit_ts: u64) -> Result<()> {
        self.log
            .ack_slot(&self.slot, through_commit_ts, self.delivered)?;
        if let SlotSource::View(epoch, _) = &self.source
            && let Some(epoch) = epoch.upgrade()
        {
            // The acknowledgement is durable. If reclaiming fails now, the next one or the
            // next output tries again.
            let _ = epoch.collect();
        }
        Ok(())
    }

    pub fn next_event(&mut self) -> Result<Option<CdcReadEvent>> {
        self.poll(None)
    }

    pub fn next_event_blocking(
        &mut self,
        timeout: Option<Duration>,
    ) -> Result<Option<CdcReadEvent>> {
        let deadline = timeout.and_then(|t| Instant::now().checked_add(t));
        loop {
            if let Some(event) = self.poll(deadline)? {
                return Ok(Some(event));
            }
            if let SlotSource::View(epoch, _) = &self.source {
                self.log.check_slot(&self.slot)?;
                let Some(epoch) = epoch.upgrade() else {
                    return Ok(None);
                };
                if !epoch.wait(&self.slot, self.delivered + 1, deadline)? {
                    return Ok(None);
                }
                continue;
            }
            if !self
                .log
                .wait_slot(&self.slot, self.delivered + 1, deadline)?
            {
                return Ok(None);
            }
        }
    }

    fn poll(&mut self, deadline: Option<Instant>) -> Result<Option<CdcReadEvent>> {
        if let SlotSource::View(epoch, cursor) = &mut self.source {
            self.log.check_slot(&self.slot)?;
            let Some(epoch) = epoch.upgrade() else {
                return Ok(None);
            };
            let event = epoch.poll(
                &self.slot,
                self.delivered + 1,
                &self.predicates,
                cursor,
                &mut self.stats,
                deadline,
            )?;
            match &event {
                Some(CdcReadEvent::Batch(b)) => self.delivered = b.commit_ts,
                Some(CdcReadEvent::Progress { through_commit_ts }) => {
                    self.delivered = *through_commit_ts
                }
                None => {}
            }
            return Ok(event);
        }
        let SlotSource::Base(cursor) = &mut self.source else {
            unreachable!()
        };
        let first = cursor.next_commit_ts;
        let SlotHead { head, last_frame } = self.log.slot_head(&self.slot, first)?;
        if head < first || self.log.is_closed() {
            return Ok(None);
        }
        // The consumer may store what it gets, so it must not see a commit that a power loss can
        // still undo.
        match self.wal.upgrade() {
            Some(wal) => wal.sync_commits()?,
            None => return Ok(None),
        }
        for i in 0..64 {
            let next = cursor.next_commit_ts;
            if next > head || (i > 0 && deadline.is_some_and(|d| Instant::now() >= d)) {
                break;
            }
            let result = Self::read_one(
                cursor,
                head,
                &self.memory,
                &self.predicates,
                &mut self.stats,
            );
            let batch = match result {
                Err(e) => {
                    cursor.rewind_to(next);
                    return Err(e);
                }
                Ok(None) => {
                    // Both bounds come from one sample, so concurrent appends cannot hide a
                    // frame that was recorded by then and is unreadable now.
                    if last_frame >= next {
                        return Err(Error::CdcCorrupt {
                            path: self.log.cdc_dir().clone(),
                            offset: 0,
                            reason: "missing committed CDC frame".into(),
                        });
                    }
                    cursor.next_commit_ts = head.saturating_add(1);
                    break;
                }
                Ok(Some(b)) => b,
            };
            if let Err(err) = self.log.slot_head(&self.slot, next) {
                cursor.rewind_to(next);
                return Err(err);
            }
            cursor.observe_ddl_entries(batch.commit_ts, &batch.entries);
            cursor.next_commit_ts = batch.commit_ts + 1;
            if !batch.entries.is_empty() {
                self.delivered = batch.commit_ts;
                return Ok(Some(CdcReadEvent::Batch(batch)));
            }
        }
        self.log.slot_head(&self.slot, first)?;
        self.stats.progress_events += 1;
        self.delivered = cursor.position();
        Ok(Some(CdcReadEvent::Progress {
            through_commit_ts: self.delivered,
        }))
    }

    fn read_one(
        cursor: &mut LogCdcReader,
        head: u64,
        memory: &Arc<MemoryManager>,
        predicates: &Predicates,
        totals: &mut CdcSlotReaderStats,
    ) -> Result<Option<CdcBatch>> {
        let AdmittedCdcBatch {
            mut batch,
            mut reservation,
        } = match cursor.read_admitted_frame(memory, head)? {
            AdmittedReadOutcome::Empty => return Ok(None),
            AdmittedReadOutcome::TemporaryPressure { needed, .. }
            | AdmittedReadOutcome::PermanentlyOversized { needed, .. } => {
                return Err(Error::MemoryLimitExceeded {
                    requested: needed,
                    limit: memory.limit_bytes(),
                    scope: memory.scope(),
                });
            }
            AdmittedReadOutcome::Batch(b) => b,
        };
        let mut stats = *totals;
        stats.frames_examined += 1;
        stats.blocks_decoded += cursor.decoded_blocks as u64;
        stats.payload_bytes += cursor.frame_bytes as u64;
        let mut retained = 0usize;
        reservation.try_grow(batch.entries.len().saturating_mul(size_of::<CdcEntry>()))?;
        let mut kept = Vec::with_capacity(batch.entries.len());
        for entry in batch.entries {
            if let CdcEntry::ZSetDelta {
                table_id,
                schema_version,
                delta,
            } = entry
            {
                stats.rows_decoded += delta.num_rows() as u64;
                let Some(delta) = predicates.select(table_id, schema_version, &delta, memory)?
                else {
                    continue;
                };
                stats.rows_selected += delta.num_rows() as u64;
                let bytes = exec_batch_memory_bytes(&delta);
                stats.output_bytes += bytes as u64;
                if !delta.is_charged_or_pinned() {
                    stats.identity_batches += 1;
                    retained = retained
                        .saturating_add(bytes)
                        .saturating_add(batch_reservation_overhead(delta.num_columns(), true));
                } else {
                    stats.gathered_batches += 1;
                }
                kept.push(CdcEntry::ZSetDelta {
                    table_id,
                    schema_version,
                    delta,
                });
            } else {
                kept.push(entry)
            }
        }
        if retained > reservation.reserved() {
            reservation.try_grow(retained - reservation.reserved())?;
        } else {
            reservation.shrink(reservation.reserved() - retained);
        }
        let owner = Arc::new(reservation);
        for entry in &mut kept {
            if let CdcEntry::ZSetDelta { delta, .. } = entry
                && !delta.is_charged_or_pinned()
            {
                *delta = retain_shared_batch_reservation(delta.clone(), owner.clone())?;
            }
        }
        *totals = stats;
        batch.entries = kept;
        Ok(Some(batch))
    }
}
