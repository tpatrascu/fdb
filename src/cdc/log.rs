//! Thread-safe logical CDC log coordinator (`CdcLog`) managing `<db_dir>/cdc/`.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::cdc::manifest::{
    CdcManifest, CdcSegmentMeta, load_manifest, sync_dir, write_manifest_atomic,
};
use crate::cdc::segment::{
    FRAME_HEADER_LEN, SEGMENT_HEADER_LEN, SegmentWriter, parse_segment_filename,
    sanitize_active_segment, segment_filename,
};
use crate::cdc::{CdcConfig, CdcSlot, CdcStats};
use crate::error::{Error, Result};
use crate::types::{TableId, TableSchema, TxnId, ViewId};

struct CdcLogInner {
    manifest: CdcManifest,
    active_writer: Option<SegmentWriter>,
    last_commit_ts: u64,
    total_batches_appended: u64,
    segments_gc_deleted: u64,
    /// In-memory view checkpoint watermarks (reserved for Phase 6 async/durable views).
    view_watermarks: HashMap<ViewId, u64>,
    /// Table column names keyed by `TableId` for readable Arrow schemas during CDC decode.
    table_column_names: HashMap<TableId, Vec<String>>,
}

/// Logical Z-set CDC log rooted at `<db_dir>/cdc/`.
pub struct CdcLog {
    cdc_dir: PathBuf,
    config: CdcConfig,
    inner: Mutex<CdcLogInner>,
    notify_cv: Condvar,
    closed: AtomicBool,
}

impl CdcLog {
    /// Open or initialize `<db_dir>/cdc/`, cleaning up torn `.tmp` manifests, unreferenced
    /// orphan `.clog` segments, and any torn active segment tail.
    pub fn open(cdc_dir: PathBuf, config: CdcConfig) -> Result<Self> {
        config.validate()?;
        std::fs::create_dir_all(&cdc_dir)?;
        let mut manifest = load_manifest(&cdc_dir)?;

        // Sweep unreferenced orphan `.clog` files (left behind by a crash mid-rotation or GC).
        let referenced: HashSet<u64> = manifest.segments.iter().map(|s| s.seg_id).collect();
        for entry in std::fs::read_dir(&cdc_dir)? {
            let entry = entry?;
            if let Some(name) = entry.file_name().to_str()
                && let Some(seg_id) = parse_segment_filename(name)
                && !referenced.contains(&seg_id)
            {
                let _ = std::fs::remove_file(entry.path());
            }
        }

        // Verify/sanitize the active tail segment if one exists in the manifest.
        let mut active_writer: Option<SegmentWriter> = None;
        let mut manifest_dirty = false;
        if let Some(last_idx) = manifest.segments.len().checked_sub(1) {
            let prev_max_ts = if last_idx > 0 {
                manifest.segments[last_idx - 1].max_commit_ts
            } else {
                manifest.min_available_commit_ts.saturating_sub(1)
            };
            let last_seg = &mut manifest.segments[last_idx];
            if !last_seg.sealed {
                let path = cdc_dir.join(segment_filename(last_seg.seg_id));
                let sanitized = sanitize_active_segment(&path, last_seg.seg_id, prev_max_ts)?;
                if last_seg.min_commit_ts != sanitized.min_commit_ts
                    || last_seg.max_commit_ts != sanitized.max_commit_ts
                    || last_seg.data_end_offset != sanitized.data_end_offset
                    || last_seg.byte_len != sanitized.byte_len
                    || last_seg.frame_count != sanitized.frame_count
                    || last_seg.sealed != sanitized.sealed
                {
                    last_seg.min_commit_ts = sanitized.min_commit_ts;
                    last_seg.max_commit_ts = sanitized.max_commit_ts;
                    last_seg.data_end_offset = sanitized.data_end_offset;
                    last_seg.byte_len = sanitized.byte_len;
                    last_seg.frame_count = sanitized.frame_count;
                    last_seg.sealed = sanitized.sealed;
                    manifest_dirty = true;
                }
                if !sanitized.sealed {
                    active_writer = Some(SegmentWriter::open_existing(path, sanitized)?);
                }
            }
        }

        let seg_max_ts = manifest
            .segments
            .iter()
            .rev()
            .find(|s| s.frame_count > 0)
            .map(|s| s.max_commit_ts)
            .unwrap_or(0);
        let last_commit_ts = seg_max_ts.max(manifest.flushed_commit_ts);
        if manifest_dirty {
            manifest.flushed_commit_ts = last_commit_ts;
            write_manifest_atomic(&cdc_dir, &mut manifest)?;
        }

        Ok(Self {
            cdc_dir,
            config,
            inner: Mutex::new(CdcLogInner {
                manifest,
                active_writer,
                last_commit_ts,
                total_batches_appended: 0,
                segments_gc_deleted: 0,
                view_watermarks: HashMap::new(),
                table_column_names: HashMap::new(),
            }),
            notify_cv: Condvar::new(),
            closed: AtomicBool::new(false),
        })
    }

    #[inline]
    pub fn cdc_dir(&self) -> &PathBuf {
        &self.cdc_dir
    }

    #[inline]
    pub fn config(&self) -> &CdcConfig {
        &self.config
    }

    /// Returns `true` if logical CDC frames should be recorded on commit (either globally
    /// enabled via `CdcConfig::enabled` or pinned by at least one registered slot/view).
    pub fn should_record(&self) -> bool {
        if self.config.enabled {
            return true;
        }
        let guard = self.inner.lock().unwrap();
        !guard.manifest.slots.is_empty() || !guard.view_watermarks.is_empty()
    }

    /// Record or update a table's column names so `CdcReader` produces named Arrow fields.
    pub fn register_table_schema(&self, schema: &TableSchema) {
        let names: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
        let mut guard = self.inner.lock().unwrap();
        guard.table_column_names.insert(schema.table_id, names);
    }

    /// Look up cached column names for `table_id` (if known).
    pub fn table_column_names(&self, table_id: TableId) -> Option<Vec<String>> {
        let guard = self.inner.lock().unwrap();
        guard.table_column_names.get(&table_id).cloned()
    }

    /// Highest `commit_ts` currently appended to `CdcLog`.
    pub fn last_commit_ts(&self) -> u64 {
        self.inner.lock().unwrap().last_commit_ts
    }

    /// Lowest `commit_ts` still available on disk (`0` if nothing has been evicted).
    pub fn min_available_commit_ts(&self) -> u64 {
        self.inner.lock().unwrap().manifest.min_available_commit_ts
    }

    /// Append a committed transaction or DDL frame in strict monotonic `commit_ts` order.
    pub fn append_committed(&self, commit_ts: u64, txn_id: TxnId, payload: &[u8]) -> Result<()> {
        let mut guard = self.inner.lock().unwrap();
        if commit_ts <= guard.last_commit_ts {
            return Err(Error::CdcCorrupt {
                path: self.cdc_dir.clone(),
                offset: 0,
                reason: format!(
                    "CdcLog::append_committed requires strictly monotonic commit_ts ({commit_ts} <= {})",
                    guard.last_commit_ts
                ),
            });
        }

        let frame_bytes = (FRAME_HEADER_LEN + payload.len()) as u64;

        // Rotate active segment if it already has at least 1 frame and adding this frame would
        // exceed `segment_size_bytes`.
        let needs_rotate = guard.active_writer.as_ref().is_some_and(|w| {
            w.frame_count() > 0
                && w.write_offset().saturating_add(frame_bytes)
                    > self.config.segment_size_bytes as u64
        });

        if needs_rotate {
            self.rotate_active_segment_locked(&mut guard, commit_ts)?;
        } else if guard.active_writer.is_none() {
            self.open_new_active_segment_locked(&mut guard, commit_ts)?;
        }

        let writer = guard
            .active_writer
            .as_mut()
            .expect("active segment writer must exist");
        let new_end = writer.append_frame(commit_ts, txn_id, payload)?;
        if self.config.sync_on_append {
            writer.sync_data()?;
        }
        let min_ts = writer.min_commit_ts();
        let max_ts = writer.max_commit_ts();
        let count = writer.frame_count();

        if let Some(meta) = guard.manifest.segments.last_mut() {
            meta.min_commit_ts = min_ts;
            meta.max_commit_ts = max_ts;
            meta.data_end_offset = new_end;
            meta.byte_len = new_end;
            meta.frame_count = count;
        }
        guard.last_commit_ts = commit_ts;
        guard.total_batches_appended += 1;

        self.notify_cv.notify_all();
        Ok(())
    }

    fn open_new_active_segment_locked(
        &self,
        guard: &mut CdcLogInner,
        first_commit_ts: u64,
    ) -> Result<()> {
        let seg_id = guard.manifest.next_seg_id;
        let path = self.cdc_dir.join(segment_filename(seg_id));
        let writer = SegmentWriter::create(path, seg_id, first_commit_ts)?;
        sync_dir(&self.cdc_dir)?;
        guard.manifest.next_seg_id = seg_id + 1;
        guard.manifest.segments.push(CdcSegmentMeta {
            seg_id,
            min_commit_ts: 0,
            max_commit_ts: 0,
            data_end_offset: SEGMENT_HEADER_LEN,
            byte_len: SEGMENT_HEADER_LEN,
            frame_count: 0,
            sealed: false,
        });
        write_manifest_atomic(&self.cdc_dir, &mut guard.manifest)?;
        guard.active_writer = Some(writer);
        Ok(())
    }

    fn rotate_active_segment_locked(
        &self,
        guard: &mut CdcLogInner,
        next_first_commit_ts: u64,
    ) -> Result<()> {
        if let Some(old_writer) = guard.active_writer.take() {
            let (data_end, total_len) = old_writer.seal_and_sync()?;
            if let Some(meta) = guard.manifest.segments.last_mut() {
                meta.data_end_offset = data_end;
                meta.byte_len = total_len;
                meta.sealed = true;
            }
        }
        let new_seg_id = guard.manifest.next_seg_id;
        let new_path = self.cdc_dir.join(segment_filename(new_seg_id));
        let new_writer = SegmentWriter::create(new_path, new_seg_id, next_first_commit_ts)?;
        sync_dir(&self.cdc_dir)?;
        guard.manifest.next_seg_id = new_seg_id + 1;
        guard.manifest.segments.push(CdcSegmentMeta {
            seg_id: new_seg_id,
            min_commit_ts: 0,
            max_commit_ts: 0,
            data_end_offset: SEGMENT_HEADER_LEN,
            byte_len: SEGMENT_HEADER_LEN,
            frame_count: 0,
            sealed: false,
        });
        guard.manifest.flushed_commit_ts = guard.last_commit_ts;
        guard.active_writer = Some(new_writer);

        // Run segment GC + enforce `max_retention_bytes` before/with manifest write.
        let unlinks = self.plan_gc_locked(guard);
        write_manifest_atomic(&self.cdc_dir, &mut guard.manifest)?;
        for seg_id in unlinks {
            let _ = std::fs::remove_file(self.cdc_dir.join(segment_filename(seg_id)));
            guard.segments_gc_deleted += 1;
        }
        Ok(())
    }

    /// Flush and `fdatasync` the active `.clog` segment and atomically persist `manifest.current`.
    /// Must be called by `Database::checkpoint()` BEFORE truncating `wal.log`.
    pub fn flush_and_sync(&self) -> Result<u64> {
        let mut guard = self.inner.lock().unwrap();
        if let Some(writer) = &guard.active_writer {
            writer.sync_data()?;
        }
        guard.manifest.flushed_commit_ts = guard.last_commit_ts;
        let unlinks = self.plan_gc_locked(&mut guard);
        write_manifest_atomic(&self.cdc_dir, &mut guard.manifest)?;
        for seg_id in unlinks {
            let _ = std::fs::remove_file(self.cdc_dir.join(segment_filename(seg_id)));
            guard.segments_gc_deleted += 1;
        }
        Ok(guard.last_commit_ts)
    }

    /// Create a durable CDC slot starting from `from_commit_ts` (inclusive).
    /// Sets `acked_commit_ts = from_commit_ts.saturating_sub(1)`.
    pub fn create_slot(
        &self,
        name: &str,
        from_commit_ts: u64,
        table_filter: Option<Vec<TableId>>,
    ) -> Result<CdcSlot> {
        let acked = from_commit_ts.saturating_sub(1);
        self.create_slot_acked(name, acked, table_filter)
    }

    /// Create a durable CDC slot with an exact `acked_commit_ts` (used by
    /// `Database::create_cdc_slot_with_snapshot` where `acked_commit_ts == snap.read_ts`).
    pub fn create_slot_acked(
        &self,
        name: &str,
        acked_commit_ts: u64,
        table_filter: Option<Vec<TableId>>,
    ) -> Result<CdcSlot> {
        if name.is_empty() {
            return Err(Error::InvalidConfig(
                "CDC slot name must not be empty".into(),
            ));
        }
        let mut guard = self.inner.lock().unwrap();
        if guard.manifest.slots.iter().any(|s| s.name == name) {
            return Err(Error::CdcSlotAlreadyExists(name.to_string()));
        }
        let next_ts = acked_commit_ts.saturating_add(1);
        if guard.manifest.min_available_commit_ts > 0
            && next_ts < guard.manifest.min_available_commit_ts
        {
            return Err(Error::CdcSlotExpired {
                slot: name.to_string(),
                requested_ts: next_ts,
                min_available_ts: guard.manifest.min_available_commit_ts,
            });
        }
        let slot = CdcSlot {
            name: name.to_string(),
            acked_commit_ts,
            table_filter,
        };
        guard.manifest.slots.push(slot.clone());
        write_manifest_atomic(&self.cdc_dir, &mut guard.manifest)?;
        Ok(slot)
    }

    /// Advance a slot's durable `acked_commit_ts` watermark and trigger segment GC.
    pub fn ack_slot(&self, name: &str, commit_ts: u64) -> Result<()> {
        let mut guard = self.inner.lock().unwrap();
        let slot = guard
            .manifest
            .slots
            .iter_mut()
            .find(|s| s.name == name)
            .ok_or_else(|| Error::CdcSlotNotFound(name.to_string()))?;
        if commit_ts > slot.acked_commit_ts {
            slot.acked_commit_ts = commit_ts;
        }
        let unlinks = self.plan_gc_locked(&mut guard);
        write_manifest_atomic(&self.cdc_dir, &mut guard.manifest)?;
        for seg_id in unlinks {
            let _ = std::fs::remove_file(self.cdc_dir.join(segment_filename(seg_id)));
            guard.segments_gc_deleted += 1;
        }
        Ok(())
    }

    /// Delete a durable CDC slot and trigger segment GC.
    pub fn drop_slot(&self, name: &str) -> Result<()> {
        let mut guard = self.inner.lock().unwrap();
        let pos = guard
            .manifest
            .slots
            .iter()
            .position(|s| s.name == name)
            .ok_or_else(|| Error::CdcSlotNotFound(name.to_string()))?;
        guard.manifest.slots.remove(pos);
        let unlinks = self.plan_gc_locked(&mut guard);
        write_manifest_atomic(&self.cdc_dir, &mut guard.manifest)?;
        for seg_id in unlinks {
            let _ = std::fs::remove_file(self.cdc_dir.join(segment_filename(seg_id)));
            guard.segments_gc_deleted += 1;
        }
        Ok(())
    }

    pub fn get_slot(&self, name: &str) -> Result<CdcSlot> {
        let guard = self.inner.lock().unwrap();
        guard
            .manifest
            .slots
            .iter()
            .find(|s| s.name == name)
            .cloned()
            .ok_or_else(|| Error::CdcSlotNotFound(name.to_string()))
    }

    pub fn list_slots(&self) -> Vec<CdcSlot> {
        self.inner.lock().unwrap().manifest.slots.clone()
    }

    /// Register or advance an in-memory view checkpoint watermark (used in Phase 6).
    pub fn update_view_watermark(&self, view_id: ViewId, commit_ts: u64) {
        let mut guard = self.inner.lock().unwrap();
        guard.view_watermarks.insert(view_id, commit_ts);
    }

    pub fn remove_view_watermark(&self, view_id: ViewId) {
        let mut guard = self.inner.lock().unwrap();
        guard.view_watermarks.remove(&view_id);
    }

    /// Snapshot current operational statistics.
    pub fn stats(&self) -> CdcStats {
        let guard = self.inner.lock().unwrap();
        let bytes_retained: u64 = guard.manifest.segments.iter().map(|s| s.byte_len).sum();
        let min_pinned_commit_ts = Self::min_pinned_ts_locked(&guard).unwrap_or(0);
        CdcStats {
            segments: guard.manifest.segments.len(),
            bytes_retained,
            last_commit_ts: guard.last_commit_ts,
            min_available_commit_ts: guard.manifest.min_available_commit_ts,
            min_pinned_commit_ts,
            total_batches_appended: guard.total_batches_appended,
            segments_gc_deleted: guard.segments_gc_deleted,
        }
    }

    /// Mark the log closed and wake all threads blocked in `wait_for_commit_ts`.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let _guard = self.inner.lock().unwrap();
        self.notify_cv.notify_all();
    }

    #[inline]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Compute the minimum pinned `commit_ts` across all durable slots and view watermarks.
    fn min_pinned_ts_locked(guard: &CdcLogInner) -> Option<u64> {
        guard
            .manifest
            .slots
            .iter()
            .map(|s| s.acked_commit_ts)
            .chain(guard.view_watermarks.values().copied())
            .min()
    }

    /// Identify sealed segments eligible for GC either because all pinned consumers have acked
    /// past them OR because total retained bytes exceed `config.max_retention_bytes`.
    /// Updates `manifest.segments` and `manifest.min_available_commit_ts` in place and returns
    /// the `seg_id`s to unlink after persisting `manifest.current`.
    fn plan_gc_locked(&self, guard: &mut CdcLogInner) -> Vec<u64> {
        let mut to_unlink = Vec::new();

        // 1. Delete sealed segments fully acked by every pinned slot / view watermark.
        if let Some(min_pinned) = Self::min_pinned_ts_locked(guard) {
            while let Some(first) = guard.manifest.segments.first() {
                if first.sealed && first.max_commit_ts <= min_pinned {
                    let removed = guard.manifest.segments.remove(0);
                    if removed.max_commit_ts > 0 {
                        guard.manifest.min_available_commit_ts = guard
                            .manifest
                            .min_available_commit_ts
                            .max(removed.max_commit_ts + 1);
                    }
                    to_unlink.push(removed.seg_id);
                } else {
                    break;
                }
            }
        }

        // 2. Enforce `max_retention_bytes`: evict oldest sealed segments until within cap.
        let cap = self.config.max_retention_bytes as u64;
        loop {
            let retained: u64 = guard.manifest.segments.iter().map(|s| s.byte_len).sum();
            if retained <= cap {
                break;
            }
            let Some(first) = guard.manifest.segments.first() else {
                break;
            };
            if !first.sealed {
                // Never evict the currently active segment.
                break;
            }
            let removed = guard.manifest.segments.remove(0);
            if removed.max_commit_ts > 0 {
                guard.manifest.min_available_commit_ts = guard
                    .manifest
                    .min_available_commit_ts
                    .max(removed.max_commit_ts + 1);
            }
            to_unlink.push(removed.seg_id);
        }

        to_unlink
    }

    /// Snapshot metadata needed by `CdcReader` to locate or refresh the segment containing
    /// `target_commit_ts`.
    pub(crate) fn segment_for_commit_ts(
        &self,
        target_commit_ts: u64,
        slot_name: Option<&str>,
    ) -> Result<Option<CdcSegmentMeta>> {
        let guard = self.inner.lock().unwrap();
        let min_avail = guard.manifest.min_available_commit_ts;
        if min_avail > 0 && target_commit_ts < min_avail {
            return Err(Error::CdcSlotExpired {
                slot: slot_name.unwrap_or("<adhoc>").to_string(),
                requested_ts: target_commit_ts,
                min_available_ts: min_avail,
            });
        }
        for seg in &guard.manifest.segments {
            if seg.frame_count == 0 {
                continue;
            }
            if seg.max_commit_ts >= target_commit_ts {
                return Ok(Some(seg.clone()));
            }
        }
        Ok(None)
    }

    /// Refresh metadata for a specific segment `seg_id` currently open in a `CdcReader`.
    pub(crate) fn segment_meta(&self, seg_id: u64) -> Option<CdcSegmentMeta> {
        let guard = self.inner.lock().unwrap();
        guard
            .manifest
            .segments
            .iter()
            .find(|s| s.seg_id == seg_id)
            .cloned()
    }

    /// Block until `last_commit_ts >= target_commit_ts`, `self.is_closed()`, or `timeout` elapses.
    /// Returns `true` if new data may be available (`last_commit_ts >= target_commit_ts`).
    pub(crate) fn wait_for_commit_ts(
        &self,
        target_commit_ts: u64,
        timeout: Option<Duration>,
    ) -> bool {
        let deadline = timeout.map(|d| Instant::now() + d);
        let mut guard = self.inner.lock().unwrap();
        loop {
            if guard.last_commit_ts >= target_commit_ts {
                return true;
            }
            if self.closed.load(Ordering::Acquire) {
                return false;
            }
            match deadline {
                None => {
                    guard = self.notify_cv.wait(guard).unwrap();
                }
                Some(dl) => {
                    let now = Instant::now();
                    if now >= dl {
                        return false;
                    }
                    let (new_guard, res) = self.notify_cv.wait_timeout(guard, dl - now).unwrap();
                    guard = new_guard;
                    if res.timed_out() {
                        return guard.last_commit_ts >= target_commit_ts;
                    }
                }
            }
        }
    }
}
