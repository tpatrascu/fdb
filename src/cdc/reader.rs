//! Sequential and blocking-tail reader over the logical Z-set CDC log (`CdcReader`).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::cdc::codec::unpack_frame_entries;
use crate::cdc::log::CdcLog;
use crate::cdc::segment::{SegmentReader, segment_filename};
use crate::cdc::{CdcBatch, CdcDdlEvent, CdcEntry};
use crate::error::{Error, Result};
use crate::types::TableId;

/// Cursor reading committed Z-set batches in strict `commit_ts` order from a [`CdcLog`].
pub struct CdcReader {
    log: Arc<CdcLog>,
    next_commit_ts: u64,
    slot_name: Option<String>,
    table_filter: Option<HashSet<TableId>>,
    current_seg: Option<SegmentReader>,
    /// Local schema column names discovered from `CreateTable`/`AddColumn` DDL events in the stream
    /// (ensures readable column names even if a table was subsequently dropped before reopen).
    local_col_names: HashMap<TableId, Vec<String>>,
}

impl CdcReader {
    pub(crate) fn new(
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
        })
    }

    /// Returns the highest `commit_ts` returned (or skipped) so far (`0` before reading commit 1).
    #[inline]
    pub fn position(&self) -> u64 {
        self.next_commit_ts.saturating_sub(1)
    }

    /// Non-blocking read of the next committed [`CdcBatch`] matching `table_filter` (if any).
    /// Returns `Ok(None)` when caught up to the live head of the log.
    pub fn next_batch(&mut self) -> Result<Option<CdcBatch>> {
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

            // Observe DDL events to keep local column names accurate across replays/drops.
            for entry in &entries {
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

            let filtered: Vec<CdcEntry> = match &self.table_filter {
                None => entries,
                Some(filter) => entries
                    .into_iter()
                    .filter(|e| match e {
                        CdcEntry::ZSetDelta { table_id, .. } => filter.contains(table_id),
                        CdcEntry::Ddl(ddl) => filter.contains(&ddl.table_id()),
                    })
                    .collect(),
            };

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

    /// Blocking tail: waits on the log's condition variable until the next matching [`CdcBatch`]
    /// arrives, `timeout` expires, or the owning `Database` is dropped.
    pub fn next_batch_blocking(&mut self, timeout: Option<Duration>) -> Result<Option<CdcBatch>> {
        let deadline = timeout.map(|d| Instant::now() + d);
        loop {
            // Sampled *before* `next_batch()`, so an append that lands in the window between
            // the read and the wait raises the watermark above `watermark_before` and is simply
            // picked up by the next iteration. Sampling it after the read would make that
            // perfectly normal interleaving indistinguishable from real divergence.
            let watermark_before = self.log.last_commit_ts();
            if let Some(batch) = self.next_batch()? {
                return Ok(Some(batch));
            }
            if self.log.is_closed() {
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
            let woke = self.log.wait_for_commit_ts(self.next_commit_ts, remaining);
            if !woke && self.log.is_closed() {
                // One final check in case a commit landed right before close.
                return self.next_batch();
            }
            if !woke && deadline.is_some_and(|dl| Instant::now() >= dl) {
                return self.next_batch();
            }
            // `wait_for_commit_ts` reports `true` as soon as the watermark reaches the target,
            // returning immediately when it already did. If the watermark has not moved and it
            // still promises a frame at or after the position `next_batch()` just failed to read
            // from, no amount of further waiting can help: the log is advertising data it cannot
            // deliver. Looping would spin at 100% CPU -- forever when `timeout` is `None`, and
            // for the whole timeout otherwise, after which `Ok(None)` would misreport the gap as
            // "caught up" (F-012). `next_commit_ts` is read here, after that `next_batch()`,
            // because it legitimately advances past frames the table filter excluded.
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

    fn next_raw_frame(&mut self) -> Result<Option<crate::cdc::segment::RawCdcFrame>> {
        // The segment this call already opened and drained without producing a frame.
        //
        // `segment_for_commit_ts` picks the first segment whose `max_commit_ts` reaches
        // `self.next_commit_ts`, so with `next_commit_ts` fixed it is a pure function of the
        // manifest and keeps returning the same `seg_id`. Re-selecting an id this call has
        // already drained therefore proves the manifest's `max_commit_ts` overstates the frames
        // the file can actually yield: a *sealed* segment never gains frames, and the live tail
        // of an *unsealed* segment returns `Ok(None)` below instead of looping, so
        // `next_commit_ts` cannot have advanced in between. Without this guard the loop re-opens
        // the same file forever and even the non-blocking `next_batch()` never returns (F-012).
        let mut drained_seg_id: Option<u64> = None;
        loop {
            // Check expiration before attempting to read.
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

            // Refresh bounds on currently open segment (in case new frames were appended or it was sealed).
            if let Some(reader) = self.current_seg.as_mut() {
                let seg_id = reader.seg_id();
                if let Some(meta) = self.log.segment_meta(seg_id) {
                    reader.update_bounds(meta.sealed, meta.data_end_offset);
                    if let Some(frame) = reader.next_frame()? {
                        return Ok(Some(frame));
                    }
                    if !meta.sealed {
                        // Caught up to the live end of the active segment.
                        return Ok(None);
                    }
                    // Reached end of sealed segment; advance to the next segment.
                    drained_seg_id = Some(seg_id);
                    self.current_seg = None;
                } else {
                    // Segment was evicted/GC'd while open.
                    self.current_seg = None;
                }
            }

            // Locate the next segment covering `self.next_commit_ts`.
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
}
