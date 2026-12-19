//! Thread-safe logical CDC log coordinator (`CdcLog`) managing `<db_dir>/cdc/`.

use super::view_log::fault::{Step, reached};
use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use crate::cdc::manifest::{
    CdcManifest, CdcSegmentMeta, MANIFEST_CURRENT_FILE, ManifestLoad, load_manifest, sync_dir,
    write_manifest_atomic,
};
use crate::cdc::segment::{
    FRAME_HEADER_LEN, SEGMENT_HEADER_LEN, SanitizedSegment, SegmentWriter, parse_segment_filename,
    sanitize_active_segment, segment_filename, segment_has_no_valid_frame, segment_prefix_through,
    truncate_segment,
};
use crate::cdc::{CdcConfig, CdcDegradation, CdcSlot, CdcStats};
use crate::error::{Error, Result};
use crate::types::{TableId, TableSchema, TxnId, ViewId};

/// History that materialized views need, by what it is needed for. Each entry keeps every frame
/// after its `commit_ts`. The kinds advance independently, so that an async worker reading
/// ahead does not give up the frames a restart would replay.
#[derive(Debug, Default)]
struct ViewPins {
    /// Snapshot cut of a view under construction.
    seeds: HashMap<ViewId, u64>,
    /// Position of an async worker.
    positions: HashMap<ViewId, u64>,
    /// Cut of the durable checkpoint a reopen would restore.
    checkpoints: HashMap<ViewId, u64>,
}

impl ViewPins {
    fn min(&self) -> Option<u64> {
        [&self.seeds, &self.positions, &self.checkpoints]
            .into_iter()
            .flat_map(|pins| pins.values().copied())
            .min()
    }

    fn is_empty(&self) -> bool {
        self.seeds.is_empty() && self.positions.is_empty() && self.checkpoints.is_empty()
    }
}

struct CdcLogInner {
    manifest: CdcManifest,
    active_writer: Option<SegmentWriter>,
    last_commit_ts: u64,
    /// Highest `commit_ts` known to have completed Stage 3 (including commits that emitted no
    /// CDC frame, tracked when async materialized views exist so `AsyncViewWorker` advances
    /// without waiting for a non-empty commit, and commits whose frame was lost -- see
    /// `lost_frames`).
    ///
    /// This is *commit activity only*: a view checkpoint watermark is not a commit and must
    /// never raise it, or an async worker would treat the watermark as proof that every commit
    /// below it was frameless (F-002). It is also **not** a gap-free frontier on its own; the
    /// async worker must resolve it against `lost_frames` via [`ObservedFrontier::resolve`].
    observed_commit_ts: u64,
    /// Inclusive `(lowest, highest)` `commit_ts` of the commits whose frame this session failed
    /// to put into the log (a failed or refused Stage 3 append, a dropped DDL frame, a failed
    /// WAL-tail projection). Every such commit is visible in MVCC but absent from the log, so a
    /// tailing consumer positioned below one must not advance across it on the strength of
    /// `observed_commit_ts` (F-002). Commits strictly between the two bounds that are *not*
    /// lost cannot be told apart from lost ones, which is why the resolution is conservative.
    lost_frames: Option<(u64, u64)>,
    /// Frame bytes promised by outstanding [`CdcAppendTicket`]s. `prepare_append` rotates the
    /// active segment when the frame would not fit beside these promises, so a ticketed Stage 3
    /// append never rotates.
    reserved_bytes: u64,
    // The F-003 arming floor lives in `manifest.recording_complete_from` (`0` = unset): `A + 1`
    // for a consumer that armed recording at commit `A`.
    //
    // Invariant: every commit `> A` either appended its frame, or had no logical delta and so
    // legitimately has none (or is a lost frame, which degrades the log and blocks appends for
    // the rest of the session). The arm point is taken under `commit_ddl_gate.write()`, so no
    // commit is in flight, and a transaction that began before the arm and dropped its deltas
    // fails closed with `CdcConsumerRaced`. Hence when the first frame ever is appended at
    // `F`, the history is complete from `min(F, A + 1)` -- not only from `F`: a frameless
    // commit in `(A, F)` is not lost history and must not expire a consumer enrolled at `A + 1`.
    // The floor is cleared, and the clearing persisted, as soon as recording turns off, because
    // commits after that may carry deltas without frames (F-038). It is persisted when set, so
    // a reopen before the first frame keeps it; `CdcLog::open` clears it when nothing records.
    total_batches_appended: u64,
    total_bytes_appended: u64,
    segments_gc_deleted: u64,
    /// Segments GC unlinked from the manifest whose file could not actually be removed. The log
    /// stays consistent (nothing references them) but the bytes are leaked, so the count has to
    /// be observable rather than silently folded into `segments_gc_deleted`.
    segments_gc_unlink_failures: u64,
    /// In memory only: a reopen installs them again from the catalog and the view manifests.
    view_pins: ViewPins,
    enrolling: HashMap<String, ViewId>,
    /// Table column names keyed by `TableId` for readable Arrow schemas during CDC decode.
    table_column_names: HashMap<TableId, Vec<String>>,
    /// First (and only recorded) reason the logical stream is no longer known to be complete.
    /// A freshly opened `CdcLog` always starts `None`, so a successful reopen heals it.
    degradation: Option<CdcDegradation>,
    /// `true` once live commits must be refused because the frames behind the recorded
    /// degradation are *still re-projectable* from the `wal.log` logical tail. Appending past
    /// such a gap would advance `last_commit_ts` beyond it and turn a healable failure into a
    /// permanent silent hole, so every mid-session failure sets this.
    ///
    /// An open-path degradation that `CdcLog::open` itself reconciled is different: it is only
    /// set here when it is retryable. A permanent open-path gap is already acknowledged and
    /// unrecoverable, and `Database::open` runs the WAL-tail projection *after* `CdcLog::open`,
    /// so refusing later appends would wedge the database read-only without protecting anything.
    appends_blocked: bool,
}

/// A segment-GC decision computed against a candidate manifest, before anything is visible.
///
/// Produced by `CdcLog::plan_gc` and applied by `CdcLog::commit_gc_plan_locked`, which persists
/// `manifest` before committing it in memory and unlinking `to_unlink` (F-014).
struct GcPlan {
    /// The manifest as it should be once GC is durable.
    manifest: CdcManifest,
    /// Segment files to unlink, only after `manifest` has been persisted.
    to_unlink: Vec<u64>,
}

/// The observed commit head and lost-frame range, sampled together by
/// [`CdcLog::observed_frontier`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct ObservedFrontier {
    head: u64,
    lost_frames: Option<(u64, u64)>,
}

impl ObservedFrontier {
    /// Resolve how far a consumer whose next unread `commit_ts` is `position + 1`, and that has
    /// just found no further readable frame, may advance.
    ///
    /// Returns the gap-free `commit_ts` it may treat as applied (never below `position`) and,
    /// when a lost frame lies ahead of `position`, the inclusive `commit_ts` range known to
    /// contain the first one. Such a gap can never be filled by this session (appends past it
    /// are refused until a reopen re-projects the `wal.log` tail), so it is terminal for the
    /// consumer. A lost frame at or below `position` is behind the consumer and is ignored.
    pub(crate) fn resolve(&self, position: u64) -> (u64, Option<(u64, u64)>) {
        match self.lost_frames {
            Some((first, last)) if last > position => {
                if first > position {
                    // Every commit in `(position, first)` is frameless: no lost frame there and
                    // the reader found no frame either.
                    (first - 1, Some((first, first)))
                } else {
                    // Some lost frame lies in `(position, last]`, but the range cannot say which
                    // commit, so nothing past `position` is provably gap-free.
                    (position, Some((position + 1, last)))
                }
            }
            _ => (position.max(self.head), None),
        }
    }
}

/// See [`CdcLog::slot_head`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct SlotHead {
    pub(crate) head: u64,
    pub(crate) last_frame: u64,
}

/// Space in the active `.clog` segment promised to one commit's frame by
/// [`CdcLog::prepare_append`]. Consumed by [`CdcLog::append_committed_ticketed`]; dropping an
/// unconsumed ticket (an aborted commit) withdraws the promise.
///
/// Used only on the committing thread, hence the `Cell`.
pub(crate) struct CdcAppendTicket<'a> {
    log: &'a CdcLog,
    bytes: Cell<u64>,
}

impl CdcAppendTicket<'_> {
    /// Withdraw the promise under `inner`, returning the promised bytes (`0` once consumed or if
    /// nothing was promised).
    fn take_locked(&self, guard: &mut CdcLogInner) -> u64 {
        let bytes = self.bytes.replace(0);
        guard.reserved_bytes = guard.reserved_bytes.saturating_sub(bytes);
        bytes
    }
}

impl Drop for CdcAppendTicket<'_> {
    fn drop(&mut self) {
        if self.bytes.get() > 0 {
            let mut guard = self.log.lock_inner();
            self.take_locked(&mut guard);
        }
    }
}

/// One-shot test fault injected into the `manifest.current` write.
#[cfg(test)]
type ManifestWriteHook = Box<dyn FnOnce() -> Result<()> + Send>;

/// Logical Z-set CDC log rooted at `<db_dir>/cdc/`.
pub struct CdcLog {
    cdc_dir: PathBuf,
    config: CdcConfig,
    inner: Mutex<CdcLogInner>,
    /// Serializes `prepare_append`, so concurrent committers decide segment rotation one at a
    /// time against the same promised-byte total.
    rotate_lock: Mutex<()>,
    notify_cv: Condvar,
    closed: AtomicBool,

    /// One-shot hook failing the next `manifest.current` write, so the transactional-GC
    /// guarantee (nothing evicted in memory, nothing unlinked) is testable deterministically.
    #[cfg(test)]
    test_manifest_write_hook: Mutex<Option<ManifestWriteHook>>,
}

impl CdcLog {
    /// Open or initialize `<db_dir>/cdc/`, reconciling whatever the directory actually holds:
    /// recovering a lost or corrupt `manifest.current`, sweeping genuinely dead orphan `.clog`
    /// files, dropping a truncated segment tail, and truncating any torn active segment tail.
    ///
    /// # Fail-safe contract
    ///
    /// A CDC-side fault must neither take the database offline nor silently destroy data, so
    /// three classes of damage are *reconciled* and reported through [`CdcDegradation`] instead
    /// of returned as errors:
    ///
    /// 1. A missing or undecodable `manifest.current` falls back to a verifying
    ///    `manifest.*.tmp`, and failing that is rebuilt by scanning the `.clog` segments
    ///    (durable slot state is the only thing a scan cannot recover).
    /// 2. The orphan sweep only unlinks a file it can prove is not live data.
    /// 3. A referenced segment file that is missing or too short to hold its header is a
    ///    truncated tail: its meta (and every later meta) is dropped and `Database::open`'s
    ///    WAL-tail projection refills whatever `wal.log` can still supply.
    ///
    /// What stays fatal: an invalid `CdcConfig`; failure to create `cdc/`, to `read_dir` it, or
    /// to `stat` a referenced segment for any reason other than `NotFound`; a non-`NotFound`
    /// read failure on `manifest.current` (EIO/EACCES means the directory itself is unreadable,
    /// so a segment scan would be no more trustworthy than the manifest); failure to persist a
    /// recovered manifest via `write_manifest_atomic` (recovery that cannot be made durable
    /// must not be reported as success); and a *present, header-bearing* referenced segment
    /// that fails `sanitize_active_segment` (bad magic, header CRC mismatch, `seg_id` mismatch,
    /// unsupported version, or an I/O error). The last case is deliberate: those bytes are
    /// still there and every frame carries its own CRC, so the file may well hold recoverable
    /// data -- discarding it would be exactly the silent destruction this contract exists to
    /// prevent, so an operator is asked to look instead.
    pub fn open(cdc_dir: PathBuf, config: CdcConfig) -> Result<Self> {
        config.validate()?;
        std::fs::create_dir_all(&cdc_dir)?;

        // The last rename may not have been synced before a crash. Slots must not go back behind
        // what is done from here on because of what this manifest says.
        reached(&cdc_dir, Step::SlotsDirSync)?;
        sync_dir(&cdc_dir)?;

        let mut manifest_dirty = false;
        let mut degradation: Option<CdcDegradation> = None;
        // Only `manifest.current` itself proves which generations were published.
        let mut allocator_verified = false;
        let mut manifest = match load_manifest(&cdc_dir)? {
            ManifestLoad::Verified {
                manifest,
                adopted_tmp_seq: None,
                ..
            } => {
                allocator_verified = true;
                manifest
            }
            ManifestLoad::Verified {
                mut manifest,
                adopted_tmp_seq: Some(seq),
                reason,
            } => {
                // An adopted `.tmp` may predate segment creations, so its `next_seg_id` is not
                // authoritative: leaving it low would both let the sweep below mistake a live
                // segment for a crashed-mid-rotation orphan and let a later rotation overwrite
                // an existing file. Raise it past every `.clog` on disk.
                if let Some(highest) = highest_segment_id_on_disk(&cdc_dir)?
                    && manifest.next_seg_id <= highest
                {
                    manifest.next_seg_id = highest.saturating_add(1);
                }
                manifest_dirty = true;
                degradation = Some(CdcDegradation {
                    reason: format!(
                        "CDC {}; adopted and promoted the verified manifest.{seq}.tmp in its \
                         place, so durable slots must be recreated",
                        reason.unwrap_or_else(|| MANIFEST_CURRENT_FILE.to_string())
                    ),
                    at_commit_ts: manifest.flushed_commit_ts,
                    retryable: false,
                });
                manifest
            }
            ManifestLoad::Unusable { reason } => match rebuild_manifest_from_segments(&cdc_dir)? {
                Some(rebuilt) => {
                    manifest_dirty = true;
                    degradation = Some(CdcDegradation {
                        reason: format!(
                            "CDC manifest was rebuilt by scanning {} on-disk .clog segment(s) \
                             because {reason}; the segment history survived but durable slot \
                             state was lost and every CDC slot must be recreated",
                            rebuilt.segments.len()
                        ),
                        at_commit_ts: rebuilt.flushed_commit_ts,
                        retryable: false,
                    });
                    rebuilt
                }
                // Nothing on disk to reconcile: a brand-new (or fully wiped) `cdc/`.
                None => CdcManifest::initial(),
            },
        };

        let floor = match super::manifest::generation_floor(&cdc_dir) {
            // The manifest's own allocator covers every published generation, so a damaged
            // floor is redundant here. Rewrite it for a later manifest loss. Without a verified
            // manifest the damage stays fatal, because a destination receipt could be reused.
            Err(Error::CdcCorrupt { .. }) if allocator_verified => {
                super::manifest::reserve_generation(&cdc_dir, manifest.next_generation)?;
                manifest.next_generation
            }
            floor => floor?,
        };
        if manifest.next_generation < floor {
            manifest.next_generation = floor;
            manifest_dirty = true;
        }
        // Sweep unreferenced orphan `.clog` files (left behind by a crash mid-rotation or GC),
        // but only ones that are provably not live data.
        //
        // Pre-fix this unlinked *every* unreferenced parseable segment. Because a missing
        // `manifest.current` used to load as an empty manifest, restoring a backup without it
        // (or losing it to a filesystem fault) silently deleted the complete CDC history
        // (F-006). A file is now removed only when its `seg_id` is past `next_seg_id` -- a
        // crash mid-rotation, which can only have gotten as far as the 32-byte header, since
        // `open_new_active_segment_locked` persists the manifest immediately after creating the
        // file -- or when a read-only probe proves it holds no valid frame.
        let referenced: HashSet<u64> = manifest.segments.iter().map(|s| s.seg_id).collect();
        for entry in std::fs::read_dir(&cdc_dir)? {
            let entry = entry?;
            if let Some(name) = entry.file_name().to_str()
                && let Some(seg_id) = parse_segment_filename(name)
                && !referenced.contains(&seg_id)
                && (seg_id >= manifest.next_seg_id || segment_has_no_valid_frame(&entry.path()))
            {
                let _ = std::fs::remove_file(entry.path());
            }
        }

        // Reconcile a referenced segment file that is missing, or too short to hold even its
        // 32-byte header, as a *truncated tail* rather than a fatal open (F-026).
        //
        // The rule: let `i` be the lowest index whose segment file is absent or shorter than
        // `SEGMENT_HEADER_LEN`. Every meta from `i` onwards is dropped, not just `i` itself.
        // Segment metas are in ascending `commit_ts` order, so segment `i` is a hole in a
        // totally ordered stream: a consumer could not read past it without silently skipping
        // the gap, and every later segment holds strictly larger `commit_ts`, so dropping them
        // keeps the manifest describing exactly a contiguous prefix of the stream. The files of
        // the dropped segments are deliberately left on disk (never unlinked): if `wal.log` was
        // already checkpointed past them they are the only copy of their frames.
        let mut truncated_tail = false;
        let mut hole: Option<(usize, &str)> = None;
        for (idx, seg) in manifest.segments.iter().enumerate() {
            let path = cdc_dir.join(segment_filename(seg.seg_id));
            match std::fs::metadata(&path) {
                Ok(md) if md.len() >= SEGMENT_HEADER_LEN => {}
                Ok(_) => {
                    hole = Some((idx, "is shorter than a segment header"));
                    break;
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    hole = Some((idx, "is missing"));
                    break;
                }
                Err(err) => return Err(err.into()),
            }
        }
        if let Some((idx, why)) = hole {
            let dropped: Vec<u64> = manifest.segments[idx..].iter().map(|s| s.seg_id).collect();
            let surviving_max = manifest.segments[..idx]
                .iter()
                .filter(|s| s.frame_count > 0)
                .map(|s| s.max_commit_ts)
                .max()
                .unwrap_or(0);
            degradation = degradation.or(Some(CdcDegradation {
                reason: format!(
                    "CDC segment {} {why}, so it and every later segment were dropped from the \
                     manifest as a truncated tail (segments {dropped:?}); frames from commit_ts \
                     {} on are only recoverable from the wal.log logical tail",
                    dropped[0],
                    surviving_max.saturating_add(1)
                ),
                at_commit_ts: surviving_max.saturating_add(1),
                retryable: false,
            }));
            manifest.segments.truncate(idx);
            manifest_dirty = true;
            truncated_tail = true;
        }

        // Verify/sanitize *every* unsealed segment in the manifest, not just the last one.
        //
        // A failed `seal_and_sync` during rotation can leave an earlier segment unsealed with a
        // later segment already appended behind it. Only the final segment may stay the live
        // active writer: an earlier unsealed segment has its torn tail truncated and is then
        // really sealed (index + footer), because `plan_gc_locked` phase 2 stops at the first
        // unsealed segment and would otherwise never enforce `max_retention_bytes` again.
        let mut active_writer: Option<SegmentWriter> = None;
        let seg_count = manifest.segments.len();
        let mut prev_max_ts = manifest.min_available_commit_ts.saturating_sub(1);
        for (idx, seg) in manifest.segments.iter_mut().enumerate() {
            if seg.sealed {
                prev_max_ts = prev_max_ts.max(seg.max_commit_ts);
                continue;
            }
            let is_last = idx + 1 == seg_count;
            let path = cdc_dir.join(segment_filename(seg.seg_id));
            let sanitized = sanitize_active_segment(&path, seg.seg_id, prev_max_ts)?;
            let recorded_data_end = seg.data_end_offset;
            let mut info = sanitized;

            if is_last && info.max_commit_ts < seg.max_commit_ts {
                truncated_tail = true;
            }
            if !is_last && !info.sealed {
                // Finish the rotation that failed: truncating a mid-stream segment's torn tail
                // drops frames no later reopen can refill (every later segment already holds a
                // strictly larger `commit_ts`), so that case is a real gap and must fail safe.
                if info.data_end_offset < recorded_data_end {
                    manifest.pending_gap = true;
                    degradation = degradation.or(Some(CdcDegradation {
                        reason: format!(
                            "CDC segment {} lost a torn tail that later segments make \
                             unrecoverable (data_end_offset {} -> {})",
                            seg.seg_id, recorded_data_end, info.data_end_offset
                        ),
                        at_commit_ts: info.max_commit_ts,
                        retryable: false,
                    }));
                }
                match SegmentWriter::open_existing(path.clone(), info)
                    .and_then(|mut w| w.seal_and_sync())
                {
                    Ok((data_end, total_len)) => {
                        info.data_end_offset = data_end;
                        info.byte_len = total_len;
                        info.sealed = true;
                    }
                    Err(err) => {
                        // Leave the manifest agreeing with the file and report the stall rather
                        // than making the database unopenable; a reopen retries the seal.
                        let retryable = matches!(err, Error::Io(_));
                        degradation = degradation.or(Some(CdcDegradation {
                            reason: format!(
                                "CDC segment {} could not be sealed at open, so retention GC \
                                 stays stalled behind it: {err}",
                                seg.seg_id
                            ),
                            at_commit_ts: info.max_commit_ts,
                            retryable,
                        }));
                    }
                }
            }

            if seg.min_commit_ts != info.min_commit_ts
                || seg.max_commit_ts != info.max_commit_ts
                || seg.data_end_offset != info.data_end_offset
                || seg.byte_len != info.byte_len
                || seg.frame_count != info.frame_count
                || seg.sealed != info.sealed
            {
                seg.min_commit_ts = info.min_commit_ts;
                seg.max_commit_ts = info.max_commit_ts;
                seg.data_end_offset = info.data_end_offset;
                seg.byte_len = info.byte_len;
                seg.frame_count = info.frame_count;
                seg.sealed = info.sealed;
                manifest_dirty = true;
            }
            prev_max_ts = prev_max_ts.max(info.max_commit_ts);
            if is_last && !info.sealed {
                active_writer = Some(SegmentWriter::open_existing(path, info)?);
            }
        }

        // Same lower bound as `append_locked`, for a log that already holds frames but whose
        // persisted `min_available_commit_ts` predates the rule (or was never set because the
        // earlier runs had CDC disabled): the oldest frame on disk is the honest floor (F-038).
        // `rebuild_manifest_from_segments` sets it from the oldest *surviving* frame only when
        // it can prove history was pruned (`seg_id > 1`); this covers the un-pruned case it
        // deliberately leaves at 0.
        if manifest.min_available_commit_ts == 0
            && let Some(first) = manifest.segments.iter().find(|s| s.frame_count > 0)
        {
            manifest.min_available_commit_ts = match manifest.recording_complete_from {
                0 => first.min_commit_ts,
                from => first.min_commit_ts.min(from),
            };
            manifest_dirty = true;
        }

        let seg_max_ts = manifest
            .segments
            .iter()
            .rev()
            .find(|s| s.frame_count > 0)
            .map(|s| s.max_commit_ts)
            .unwrap_or(0);
        // After a truncated tail the persisted `flushed_commit_ts` describes frames that are no
        // longer on disk. Reconcile `last_commit_ts` down to what actually remains so
        // `Database::open`'s WAL-tail projection refills the hole instead of skipping past it.
        let last_commit_ts = if truncated_tail {
            seg_max_ts
        } else {
            seg_max_ts.max(manifest.flushed_commit_ts)
        };
        // A recording floor left by an earlier session stays for now. Durable views keep
        // recording on as well, and only the recovered catalog says whether there are any:
        // `discard_after` clears the floor when nothing records.
        if manifest_dirty {
            manifest.flushed_commit_ts = last_commit_ts;
            write_manifest_atomic(&cdc_dir, &mut manifest)?;
        }
        let appends_blocked = degradation.as_ref().is_some_and(|d| d.retryable);

        Ok(Self {
            cdc_dir,
            config,
            inner: Mutex::new(CdcLogInner {
                manifest,
                active_writer,
                last_commit_ts,
                observed_commit_ts: last_commit_ts,
                lost_frames: None,
                reserved_bytes: 0,
                total_batches_appended: 0,
                total_bytes_appended: 0,
                segments_gc_deleted: 0,
                segments_gc_unlink_failures: 0,
                view_pins: ViewPins::default(),
                enrolling: HashMap::new(),
                table_column_names: HashMap::new(),
                degradation,
                appends_blocked,
            }),
            notify_cv: Condvar::new(),
            rotate_lock: Mutex::new(()),
            closed: AtomicBool::new(false),

            #[cfg(test)]
            test_manifest_write_hook: Mutex::new(None),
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

    /// Acquire `inner`, recovering from mutex poisoning instead of propagating it.
    ///
    /// Every `CdcLog` method goes through here. Poison must **not** propagate: [`CdcLog::close`]
    /// is called from `impl Drop for Database`, so `self.inner.lock().unwrap()` on a poisoned
    /// mutex would panic *inside* `Drop` -- and when the `Database` is dropped while a thread is
    /// already unwinding, that second panic aborts the whole process (F-036). Propagating poison
    /// would equally make every later `CdcLog` call panic, wedging the database for the rest of
    /// the session.
    ///
    /// Recovering the guard is not the same as ignoring the poison. The panic that poisoned the
    /// mutex may have unwound mid-mutation and left [`CdcLogInner`] inconsistent (a half-applied
    /// manifest candidate, a `SegmentWriter` whose in-memory offsets no longer match the file),
    /// so the first recovery **fails closed** through exactly the degradation machinery a failed
    /// append uses (F-002/F-013):
    ///
    /// * [`CdcLog::mark_degraded_locked`] records the panic as the cause and sets
    ///   `appends_blocked`, so live commits refuse to append past the gap and the frames behind
    ///   it stay in the unprojected `wal.log` logical tail for the next `Database::open` to
    ///   re-project -- a reopen therefore heals the stream.
    /// * `retryable: false`, because a panic is a permanent defect rather than a transient
    ///   `Error::Io`, which is the same classification
    ///   [`CdcLog::note_append_failure_locked`] applies.
    /// * `active_writer` is dropped for the reason that function documents: the writer's
    ///   in-memory offsets may have diverged from the file, so a later healed reopen must start
    ///   from a freshly sanitized segment.
    ///
    /// Re-running this on every subsequent acquisition is idempotent, which matters because
    /// mutex poisoning is sticky and so *every* later acquisition takes this branch:
    /// `mark_degraded_locked` only ever records the **first** reason, `appends_blocked` is a
    /// latch, and `active_writer = None` is already the recovered state.
    fn lock_inner(&self) -> MutexGuard<'_, CdcLogInner> {
        match self.inner.lock() {
            Ok(guard) => guard,
            Err(poisoned) => {
                let mut guard = poisoned.into_inner();
                let at_commit_ts = guard.last_commit_ts;
                Self::mark_degraded_locked(
                    &mut guard,
                    CdcDegradation {
                        reason: format!(
                            "a panic poisoned CdcLog::inner at last_commit_ts {at_commit_ts}; \
                             the log may have been left mid-mutation"
                        ),
                        at_commit_ts,
                        retryable: false,
                    },
                );
                guard.active_writer = None;
                guard
            }
        }
    }

    /// Returns `true` if logical CDC frames should be recorded on commit (either globally
    /// enabled via `CdcConfig::enabled` or pinned by at least one registered slot/view).
    pub fn should_record(&self) -> bool {
        if self.config.enabled {
            return true;
        }
        let guard = self.lock_inner();
        self.should_record_locked(&guard)
    }

    fn should_record_locked(&self, guard: &CdcLogInner) -> bool {
        self.config.enabled || !guard.manifest.slots.is_empty() || !guard.view_pins.is_empty()
    }

    /// Clear the arming floor once nothing makes commits record frames any more, and persist
    /// the clearing.
    ///
    /// The in-memory manifest is cleared first, so this session is correct even if the write
    /// fails; every later manifest write then carries the cleared floor.
    fn reset_recording_floor_if_idle_locked(&self, guard: &mut CdcLogInner) -> Result<()> {
        if self.should_record_locked(guard) || guard.manifest.recording_complete_from == 0 {
            return Ok(());
        }
        guard.manifest.recording_complete_from = 0;
        let mut candidate = guard.manifest.clone();
        self.write_manifest_checked(&mut candidate)?;
        guard.manifest.seq = candidate.seq;
        Ok(())
    }

    /// Record that a consumer has just armed frame recording at `commit_ts` (F-003), and
    /// persist the floor so a reopen before the first frame still honours it.
    ///
    /// Must be called with `commit_ddl_gate.write()` held, after the consumer is registered (so
    /// `should_record()` is already true) and with `commit_ts` equal to the latest published
    /// commit: then no commit is in flight and every later commit records its deltas. See
    /// `CdcLogInner` for the invariant. Retained files may predate an idle interval.
    pub(crate) fn note_recording_armed_at(&self, commit_ts: u64) -> Result<()> {
        let mut guard = self.lock_inner();
        if !self.should_record_locked(&guard) {
            return Ok(());
        }
        // An existing floor stays valid: it is cleared whenever recording turns off, so its
        // presence proves recording has been on continuously since that earlier arm point.
        if guard.manifest.recording_complete_from != 0 {
            return Ok(());
        }
        let mut candidate = guard.manifest.clone();
        candidate.recording_complete_from = commit_ts.saturating_add(1);
        self.write_manifest_checked(&mut candidate)?;
        guard.manifest = candidate;
        Ok(())
    }

    /// Discard everything the log recorded above `head`, the last commit that WAL recovery
    /// restored. Must run before [`Self::resolve_history`] and any append of the new session.
    ///
    /// Segments are written back independently of the WAL. With relaxed commit durability a
    /// rotation or checkpoint can fsync frames whose `TxnCommit` records a power loss then
    /// destroys. The database no longer holds those commits and hands out their timestamps
    /// again, so keeping the frames would deliver changes that never happened and refuse the
    /// commits that replace them.
    ///
    /// A slot acknowledged above `head` belongs to a destination that applied discarded
    /// commits. Readers fence the WAL before delivery, so this takes the loss of WAL bytes that
    /// were already synced. No tail can reconcile such a destination: the slot is removed, and
    /// the degradation says so.
    ///
    /// Whole files go first, newest first, then the manifest, then the cut of the last file. A
    /// crash at any point leaves a state from which the next open repeats the rest.
    pub(crate) fn discard_after(&self, head: u64) -> Result<()> {
        let mut guard = self.lock_inner();
        let mut m = guard.manifest.clone();
        let lost_slots: Vec<String> = m
            .slots
            .iter()
            .filter(|s| s.view_epoch.is_none() && s.acked_commit_ts > head)
            .map(|s| s.name.clone())
            .collect();
        m.slots
            .retain(|s| s.view_epoch.is_some() || s.acked_commit_ts <= head);
        // Timestamps above `head` start over, so no bound may lie past the next commit.
        m.flushed_commit_ts = m.flushed_commit_ts.min(head);
        m.min_available_commit_ts = m.min_available_commit_ts.min(head.saturating_add(1));
        m.recording_complete_from = m.recording_complete_from.min(head.saturating_add(1));
        m.reseed_through = m.reseed_through.min(head);
        if !self.config.enabled && m.slots.is_empty() && guard.view_pins.is_empty() {
            m.recording_complete_from = 0;
        }

        let mut tail: Option<(PathBuf, SanitizedSegment)> = None;
        if guard.last_commit_ts > head {
            guard.active_writer = None;
            let mut unlinked = false;
            while let Some(seg) = m.segments.last() {
                if seg.frame_count > 0 && seg.min_commit_ts <= head {
                    break;
                }
                match std::fs::remove_file(self.cdc_dir.join(segment_filename(seg.seg_id))) {
                    Ok(()) => {}
                    Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                    Err(err) => return Err(err.into()),
                }
                unlinked = true;
                m.segments.pop();
            }
            if unlinked {
                sync_dir(&self.cdc_dir)?;
            }
            if let Some(seg) = m.segments.last_mut()
                && (seg.max_commit_ts > head || !seg.sealed)
            {
                let path = self.cdc_dir.join(segment_filename(seg.seg_id));
                let info = segment_prefix_through(&path, seg.seg_id, seg.data_end_offset, head)?;
                seg.min_commit_ts = info.min_commit_ts;
                seg.max_commit_ts = info.max_commit_ts;
                seg.data_end_offset = info.data_end_offset;
                seg.byte_len = info.byte_len;
                seg.frame_count = info.frame_count;
                seg.sealed = false;
                tail = Some((path, info));
            }
        }
        if m != guard.manifest {
            self.write_manifest_checked(&mut m)?;
            guard.manifest = m;
        }
        if let Some((path, info)) = tail {
            truncate_segment(&path, info.byte_len)?;
            guard.active_writer = Some(SegmentWriter::open_existing(path, info)?);
        }
        guard.last_commit_ts = guard.last_commit_ts.min(head);
        guard.observed_commit_ts = guard.observed_commit_ts.min(head);
        if !lost_slots.is_empty() && guard.degradation.is_none() {
            guard.degradation = Some(CdcDegradation {
                reason: format!(
                    "wal.log recovered only through commit_ts {head}, behind the durable \
                     acknowledgements of CDC slots {lost_slots:?}; they were removed and must be \
                     recreated from a new snapshot"
                ),
                at_commit_ts: head.saturating_add(1),
                retryable: false,
            });
        }
        Ok(())
    }

    /// Persist loss before allowing projection to append past it. A durable
    /// checkpoint's flushed frames cannot be assumed to remain in the WAL.
    pub(crate) fn resolve_history(&self, head: u64, checkpoint_frame: u64) -> Result<()> {
        let mut guard = self.lock_inner();
        let m = &guard.manifest;
        let survived = guard
            .last_commit_ts
            .max(m.min_available_commit_ts.saturating_sub(1));
        if !m.pending_gap && survived >= checkpoint_frame {
            return Ok(());
        }
        let mut candidate = m.clone();
        let lost_through = if candidate.pending_gap {
            head
        } else {
            checkpoint_frame
        };
        candidate.reseed_through = candidate.reseed_through.max(lost_through);
        candidate.pending_gap = false;
        self.write_manifest_checked(&mut candidate)?;
        guard.manifest = candidate;
        Ok(())
    }

    pub(crate) fn record_permanent_gap(&self, ts: u64) -> Result<()> {
        let mut guard = self.lock_inner();
        let mut candidate = guard.manifest.clone();
        candidate.reseed_through = candidate.reseed_through.max(ts);
        self.write_manifest_checked(&mut candidate)?;
        guard.manifest = candidate;
        Ok(())
    }

    pub(crate) fn requires_wal_repair(&self) -> bool {
        self.lock_inner().appends_blocked
    }

    /// The lowest `commit_ts` this log can serve to a consumer created now, given that every
    /// commit up to `latest_commit_ts` is published. `latest_commit_ts + 1` means no history
    /// is available. Call with `commit_ddl_gate.write()` held.
    pub(crate) fn history_available_from(&self, latest_commit_ts: u64) -> u64 {
        let guard = self.lock_inner();
        let m = &guard.manifest;
        if m.recording_complete_from == 0 || m.pending_gap {
            return latest_commit_ts.saturating_add(1);
        }
        m.min_available_commit_ts
            .max(m.recording_complete_from)
            .max(m.reseed_through.saturating_add(1))
    }

    #[cfg(test)]
    pub(crate) fn test_recording_floor(&self) -> u64 {
        self.lock_inner().manifest.recording_complete_from
    }

    /// Record or update a table's column names so `CdcReader` produces named Arrow fields.
    pub fn register_table_schema(&self, schema: &TableSchema) {
        let names: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
        let mut guard = self.lock_inner();
        guard.table_column_names.insert(schema.table_id, names);
    }

    /// Look up cached column names for `table_id` (if known).
    pub fn table_column_names(&self, table_id: TableId) -> Option<Vec<String>> {
        let guard = self.lock_inner();
        guard.table_column_names.get(&table_id).cloned()
    }

    /// Highest `commit_ts` currently appended to `CdcLog`.
    pub fn last_commit_ts(&self) -> u64 {
        self.lock_inner().last_commit_ts
    }

    /// Lowest `commit_ts` still available on disk (`0` if nothing has been evicted).
    pub fn min_available_commit_ts(&self) -> u64 {
        self.lock_inner().manifest.min_available_commit_ts
    }

    /// Append a committed transaction or DDL frame in strict monotonic `commit_ts` order.
    ///
    /// # Degraded contract
    ///
    /// Once the log is degraded this **refuses** to append, and *any* inner failure degrades the
    /// log. Together those two rules keep the recovery invariant true by construction: no
    /// `commit_ts` can ever be appended *after* a failed one, so the failed transaction always
    /// remains in the unprojected `wal.log` tail and the next `Database::open` restores it in
    /// order. Pre-fix a failed append at `T` let `T+1` land cleanly, which advanced
    /// `last_commit_ts` past `T` and made `T` a permanent, silent mid-stream hole.
    pub fn append_committed(&self, commit_ts: u64, txn_id: TxnId, payload: &[u8]) -> Result<()> {
        self.append_frame_locking(commit_ts, txn_id, payload, true, None)
    }

    /// [`Self::append_committed`] for a frame whose space `prepare_append` promised. The frame
    /// goes into the active segment even past `segment_size_bytes`, so Stage 3 never performs
    /// the rotation fsyncs and GC itself. A ticket without a promise (its preparation failed)
    /// falls back to the inline rotation check.
    pub(crate) fn append_committed_ticketed(
        &self,
        commit_ts: u64,
        txn_id: TxnId,
        payload: &[u8],
        ticket: &CdcAppendTicket<'_>,
    ) -> Result<()> {
        self.append_frame_locking(commit_ts, txn_id, payload, true, Some(ticket))
    }

    /// Append a frame re-derived from the `wal.log` logical tail during `Database::open`.
    ///
    /// Unlike [`CdcLog::append_committed`] this does *not* refuse on an already-degraded log and
    /// does not degrade it further: the projection loop owns the skip-vs-stop policy (a permanent
    /// per-frame defect is skipped and later frames still project, because their `commit_ts` are
    /// strictly larger) and records the authoritative degradation reason itself.
    pub(crate) fn append_recovered(
        &self,
        commit_ts: u64,
        txn_id: TxnId,
        payload: &[u8],
    ) -> Result<()> {
        self.append_frame_locking(commit_ts, txn_id, payload, false, None)
    }

    /// Record an externally detected Stage 3 append failure for `commit_ts` with exactly the
    /// bookkeeping [`CdcLog::append_committed`] applies to its own failures.
    #[cfg(test)]
    pub(crate) fn record_append_failure(&self, commit_ts: u64, err: &Error) {
        let mut guard = self.lock_inner();
        Self::note_append_failure_locked(&mut guard, commit_ts, err);
        self.notify_cv.notify_all();
    }

    /// Raise the in-memory watermark above the frames the segments can actually yield,
    /// simulating the manifest/file divergence a failed `SegmentWriter` write leaves behind
    /// (the state `CdcLog::open`'s `seg_max_ts.max(manifest.flushed_commit_ts)` seeding can also
    /// produce when truncation cuts below the persisted `flushed_commit_ts`).
    #[cfg(test)]
    pub(crate) fn test_set_last_commit_ts(&self, ts: u64) {
        self.lock_inner().last_commit_ts = ts;
    }

    /// Overstate one segment's recorded `max_commit_ts`, simulating the manifest/file divergence
    /// a failed `seal_and_sync` leaves behind: the meta promises frames the file never received.
    #[cfg(test)]
    pub(crate) fn test_set_segment_max_commit_ts(&self, seg_id: u64, ts: u64) {
        let mut guard = self.lock_inner();
        let meta = guard
            .manifest
            .segments
            .iter_mut()
            .find(|s| s.seg_id == seg_id)
            .expect("segment must exist");
        meta.max_commit_ts = ts;
    }

    /// Unlink the `.clog` files GC just dropped from the manifest, counting what actually
    /// happened on the filesystem.
    ///
    /// Deliberately infallible: `write_manifest_atomic` has already persisted a manifest that
    /// does not reference these segments, so the log is consistent whatever happens here and a
    /// failed unlink only leaks bytes. Returning an error would turn a leak into a failed
    /// `ack_slot`/`flush_and_sync`/rotation, which is strictly worse.
    ///
    /// It must still be *visible*, though: incrementing `segments_gc_deleted` unconditionally
    /// (as this code used to) let the counter claim progress while every byte was still on disk,
    /// which is exactly the retention regression the counter exists to detect (F-008). A file
    /// that is already gone counts as deleted -- absent from disk is the intended end state.
    fn unlink_gc_segments_locked(&self, guard: &mut CdcLogInner, unlinks: Vec<u64>) {
        for seg_id in unlinks {
            match std::fs::remove_file(self.cdc_dir.join(segment_filename(seg_id))) {
                Ok(()) => guard.segments_gc_deleted += 1,
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                    guard.segments_gc_deleted += 1
                }
                Err(_) => guard.segments_gc_unlink_failures += 1,
            }
        }
    }

    fn append_frame_locking(
        &self,
        commit_ts: u64,
        txn_id: TxnId,
        payload: &[u8],
        live_commit: bool,
        ticket: Option<&CdcAppendTicket<'_>>,
    ) -> Result<()> {
        let mut guard = self.lock_inner();
        // Release the promise under the same lock as the append, whatever its outcome.
        let promised = ticket.is_some_and(|t| t.take_locked(&mut guard) > 0);
        if live_commit
            && guard.appends_blocked
            && let Some(d) = guard.degradation.as_ref()
        {
            let err = Error::CdcCorrupt {
                path: self.cdc_dir.clone(),
                offset: 0,
                reason: format!(
                    "CDC log is degraded at commit_ts {} ({}); refusing to append commit_ts \
                     {commit_ts} past the gap -- reopen the database to re-project the wal.log \
                     logical tail",
                    d.at_commit_ts, d.reason
                ),
            };
            // The refused commit is visible in MVCC but has no frame: a lost frame, not an
            // empty commit.
            Self::note_lost_frame_locked(&mut guard, commit_ts);
            self.notify_cv.notify_all();
            return Err(err);
        }
        match self.append_locked(&mut guard, commit_ts, txn_id, payload, promised) {
            Ok(()) => {
                self.notify_cv.notify_all();
                Ok(())
            }
            Err(err) => {
                if live_commit {
                    Self::note_append_failure_locked(&mut guard, commit_ts, &err);
                    self.notify_cv.notify_all();
                } else {
                    guard.active_writer = None;
                }
                Err(err)
            }
        }
    }

    /// Degrade the log for a failed append and drop the active writer.
    ///
    /// `Error::Io` is retryable (e.g. ENOSPC may clear), anything else is a permanent defect --
    /// the same classification `Database::open`'s projection loop uses. The writer is dropped so
    /// a later healed reopen starts from a freshly sanitized segment rather than one whose
    /// in-memory offsets may have diverged from the file.
    fn note_append_failure_locked(guard: &mut CdcLogInner, commit_ts: u64, err: &Error) {
        Self::mark_degraded_locked(
            guard,
            CdcDegradation {
                reason: format!("CDC append failed at commit_ts {commit_ts}: {err}"),
                at_commit_ts: commit_ts,
                retryable: matches!(err, Error::Io(_)),
            },
        );
        guard.active_writer = None;
        Self::note_lost_frame_locked(guard, commit_ts);
    }

    /// Record that `commit_ts` completed Stage 3 without its frame reaching the log.
    ///
    /// The commit counts as observed activity (so a tailing async worker wakes up and notices
    /// the gap instead of waiting for a later commit), and is remembered in `lost_frames` so
    /// that activity is never mistaken for a frameless commit (F-002). Callers notify
    /// `notify_cv`.
    fn note_lost_frame_locked(guard: &mut CdcLogInner, commit_ts: u64) {
        guard.lost_frames = Some(match guard.lost_frames {
            Some((lo, hi)) => (lo.min(commit_ts), hi.max(commit_ts)),
            None => (commit_ts, commit_ts),
        });
        guard.observed_commit_ts = guard.observed_commit_ts.max(commit_ts);
    }

    /// Pre-pay the segment rotation a commit of `frame_payload_len` bytes is about to force,
    /// *outside* `Database::commit_publish_state`.
    ///
    /// `append_locked` runs under the commit sequencer, so when its rotation predicate fires it
    /// performs `seal_and_sync()` + `SegmentWriter::create` + `sync_dir` + a manifest write plus
    /// a GC pass that persists the manifest again -- three to four fsyncs -- while every
    /// concurrent commit waits to publish (F-017). This runs from the commit path before any
    /// `commit_ts` is reserved and promises the frame's bytes in the active segment
    /// (`reserved_bytes`). Preparers serialize on `rotate_lock` and rotate when the frame does
    /// not fit beside the earlier promises, so committers racing at a segment boundary rotate
    /// here, one at a time. The returned ticket makes `append_committed_ticketed` skip the
    /// rotation check: a promised frame never rotates inside Stage 3. Concurrent promises may
    /// carry a segment past `segment_size_bytes` by at most their total.
    ///
    /// It must be called with no commit lock held (`CdcLog::inner` is a leaf below
    /// `commit_publish_state`, `commit_assign_lock` and the WAL locks); calling it under one of
    /// those would add a new lock-order edge.
    ///
    /// Ordering safety: a rotation stamps a timestamp into exactly one place, the `.clog`
    /// segment header's `first_commit_ts` field, and that field is write-only -- both decoders
    /// discard it (`segment.rs`: `let (seg_id, _first_ts) = ...` and `let (seg_id, _) = ...`).
    /// Real segment ordering lives in `manifest.segments[].min_commit_ts`/`max_commit_ts`, which
    /// `append_locked` derives from the frames the writer actually accepted. A segment prepared
    /// on behalf of a later `commit_ts` that then receives an earlier one first is therefore
    /// still described correctly, and readers skip `frame_count == 0` segments entirely.
    /// `last_commit_ts + 1` is used for the header purely as a plausible placeholder.
    ///
    /// Failure policy: deliberately silent. This runs pre-commit, before a `commit_ts` exists
    /// and before anything of this transaction is durable, so a failure here has nothing to
    /// degrade and no committed state to protect. `rotate_active_segment_locked` already leaves
    /// a partial failure in the consistent "no active writer + sealed meta" state that
    /// `append_locked` recovers from via `open_new_active_segment_locked`. A failed preparation
    /// returns a ticket that promises nothing, and the append falls back to the inline rotation
    /// check. Turning a failed optimization into a commit failure would reject work that would
    /// otherwise have succeeded, so the error is dropped rather than reported.
    pub(crate) fn prepare_append(&self, frame_payload_len: usize) -> CdcAppendTicket<'_> {
        let _rotating = self
            .rotate_lock
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let mut guard = self.lock_inner();
        let unbacked = CdcAppendTicket {
            log: self,
            bytes: Cell::new(0),
        };
        // A degraded log refuses live appends anyway; rotating for a commit that is about to be
        // rejected would only move bytes around.
        if guard.appends_blocked {
            return unbacked;
        }
        let frame_bytes = (FRAME_HEADER_LEN + frame_payload_len) as u64;
        if guard.active_writer.is_none() {
            let first_ts = guard.last_commit_ts.saturating_add(1);
            if self
                .open_new_active_segment_locked(&mut guard, first_ts)
                .is_err()
            {
                return unbacked;
            }
        }
        let reserved = guard.reserved_bytes;
        let needs_rotate = guard.active_writer.as_ref().is_some_and(|w| {
            (w.frame_count() > 0 || reserved > 0)
                && w.write_offset()
                    .saturating_add(reserved)
                    .saturating_add(frame_bytes)
                    > self.config.segment_size_bytes as u64
        });
        if needs_rotate {
            // Frames promised before the rotation land in the new segment. They stay counted,
            // so the new segment's limit accounts for them as well.
            let placeholder_first_ts = guard.last_commit_ts.saturating_add(1);
            if self
                .rotate_active_segment_locked(&mut guard, placeholder_first_ts)
                .is_err()
            {
                return unbacked;
            }
        }
        guard.reserved_bytes = guard.reserved_bytes.saturating_add(frame_bytes);
        CdcAppendTicket {
            log: self,
            bytes: Cell::new(frame_bytes),
        }
    }

    #[cfg(test)]
    pub(crate) fn test_reserved_bytes(&self) -> u64 {
        self.lock_inner().reserved_bytes
    }

    fn append_locked(
        &self,
        guard: &mut CdcLogInner,
        commit_ts: u64,
        txn_id: TxnId,
        payload: &[u8],
        promised: bool,
    ) -> Result<()> {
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
        // exceed `segment_size_bytes`. A promised frame never rotates here: `prepare_append`
        // already rotated for it, and only concurrent promises can push the segment past the
        // limit, by at most their total.
        let needs_rotate = !promised
            && guard.active_writer.as_ref().is_some_and(|w| {
                w.frame_count() > 0
                    && w.write_offset().saturating_add(frame_bytes)
                        > self.config.segment_size_bytes as u64
            });

        if needs_rotate {
            self.rotate_active_segment_locked(guard, commit_ts)?;
        } else if guard.active_writer.is_none() {
            self.open_new_active_segment_locked(guard, commit_ts)?;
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
        guard.observed_commit_ts = guard.observed_commit_ts.max(commit_ts);
        // `min_available_commit_ts` means "the oldest `commit_ts` this log can actually serve".
        // On a database whose earlier runs ran with `cdc.enabled = false` it stayed 0, so a slot
        // requesting commit 1 was accepted and the consumer silently received a stream that
        // began hundreds of commits late instead of `CdcSlotExpired` (F-038). The first frame
        // ever recorded is that lower bound. `commit_ts` is always >= 1, so this fires once.
        //
        // A consumer that armed recording before this first frame (`recording_complete_from`)
        // proves the commits between its arm point and this frame were frameless rather than
        // lost, so the floor is the arm point + 1 in that case (F-003).
        if guard.manifest.min_available_commit_ts == 0 {
            guard.manifest.min_available_commit_ts = match guard.manifest.recording_complete_from {
                0 => commit_ts,
                from => commit_ts.min(from),
            };
        }
        guard.total_batches_appended += 1;
        guard.total_bytes_appended += frame_bytes;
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
        self.write_manifest_checked(&mut guard.manifest)?;
        guard.active_writer = Some(writer);
        Ok(())
    }

    fn rotate_active_segment_locked(
        &self,
        guard: &mut CdcLogInner,
        next_first_commit_ts: u64,
    ) -> Result<()> {
        // Seal through `&mut` rather than taking the writer first: a failed seal used to drop the
        // writer while the segment's meta still said `sealed = false`, so the next append pushed
        // a *second* unsealed segment and `plan_gc_locked` phase 2 (which stops at the first
        // unsealed segment) could never enforce `max_retention_bytes` again.
        if let Some(old_writer) = guard.active_writer.as_mut() {
            let (data_end, total_len) = old_writer.seal_and_sync()?;
            if let Some(meta) = guard.manifest.segments.last_mut() {
                meta.data_end_offset = data_end;
                meta.byte_len = total_len;
                meta.sealed = true;
            }
            // Only once the seal succeeded: drop the writer so a failure below (segment create,
            // `sync_dir`, manifest write) leaves the consistent "no active writer + sealed meta"
            // state that `append_locked` recovers from via `open_new_active_segment_locked`.
            // Keeping a sealed writer installed would instead make the next append hit the
            // "already sealed" refusal and degrade the log over a transient failure.
            guard.active_writer = None;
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

        // Run segment GC + enforce `max_retention_bytes`, persisting before anything is visible.
        let plan = self.plan_gc_locked(guard);
        self.commit_gc_plan_locked(guard, plan)?;
        Ok(())
    }

    /// Flush and `fdatasync` the active `.clog` segment and atomically persist `manifest.current`.
    /// Must be called by `Database::checkpoint()` BEFORE truncating `wal.log`.
    pub fn flush_and_sync(&self) -> Result<u64> {
        let mut guard = self.lock_inner();
        if let Some(writer) = guard.active_writer.as_mut() {
            writer.sync_data()?;
        }
        guard.manifest.flushed_commit_ts = guard.last_commit_ts;
        let plan = self.plan_gc_locked(&guard);
        self.commit_gc_plan_locked(&mut guard, plan)?;
        Ok(guard.last_commit_ts)
    }

    pub(crate) fn create_slot_acked(&self, mut slot: CdcSlot, latest: u64) -> Result<CdcSlot> {
        let mut guard = self.lock_inner();
        if slot.view_epoch.is_some()
            || matches!(slot.subscription, super::CdcSubscription::View { .. })
            || slot.name.is_empty()
            || slot.name.len() > super::manifest::MAX_SLOT_NAME_LEN
            || slot.acked_commit_ts > latest
            || slot.acked_commit_ts == u64::MAX
        {
            return Err(Error::CdcInvalidSubscription(
                "invalid name or future start".into(),
            ));
        }
        let mut candidate = guard.manifest.clone();
        if guard.enrolling.contains_key(&slot.name)
            || candidate.slots.iter().any(|s| s.name == slot.name)
        {
            return Err(Error::CdcSlotAlreadyExists(slot.name));
        }
        if candidate.recording_complete_from == 0 {
            candidate.recording_complete_from = latest.saturating_add(1);
        }
        Self::check_coverage(&candidate, &slot.name, slot.acked_commit_ts + 1)?;
        slot.generation = candidate.next_generation;
        candidate.next_generation = slot
            .generation
            .checked_add(1)
            .ok_or_else(|| Error::CdcInvalidSubscription("generation exhausted".into()))?;
        candidate.slots.push(slot.clone());
        super::manifest::reserve_generation(&self.cdc_dir, candidate.next_generation)?;
        // The reservation stands even if the write below fails. Its outcome can be uncertain,
        // so a retry must not publish a different subscription under the same generation.
        guard.manifest.next_generation = candidate.next_generation;
        self.write_manifest_checked(&mut candidate)?;
        guard.manifest = candidate;
        Ok(slot)
    }

    pub(crate) fn references_view(&self, id: ViewId) -> bool {
        let g = self.lock_inner();
        g.enrolling.values().any(|&v| v == id)
            || g.manifest.slots.iter().any(|s| s.view_id() == Some(id))
    }

    /// Reserve the ID on disk before even creating a private output directory.
    pub(crate) fn reserve_view_slot(&self, name: &str, id: ViewId) -> Result<u64> {
        let mut g = self.lock_inner();
        if name.is_empty() || name.len() > super::manifest::MAX_SLOT_NAME_LEN {
            return Err(Error::CdcInvalidSubscription("invalid slot name".into()));
        }
        if g.enrolling.contains_key(name) || g.manifest.slots.iter().any(|s| s.name == name) {
            return Err(Error::CdcSlotAlreadyExists(name.into()));
        }
        let generation = g.manifest.next_generation;
        let next = generation
            .checked_add(1)
            .ok_or_else(|| Error::CdcInvalidSubscription("generation exhausted".into()))?;
        super::manifest::reserve_generation(&self.cdc_dir, next)?;
        g.manifest.next_generation = next;
        g.enrolling.insert(name.into(), id);
        Ok(generation)
    }

    pub(crate) fn release_view_slot(&self, name: &str) {
        self.lock_inner().enrolling.remove(name);
    }

    pub(crate) fn install_view_slot(&self, slot: &CdcSlot) -> Result<()> {
        let mut g = self.lock_inner();
        if g.enrolling.get(&slot.name).copied() != slot.view_id() || slot.view_epoch.is_none() {
            return Err(Error::CdcStaleGeneration(slot.name.clone()));
        }
        let mut m = g.manifest.clone();
        m.slots.push(slot.clone());
        if let Err(e) = self.write_manifest_checked(&mut m) {
            // Unless the directory provably lacks the slot, a reopen may find it. Keep the
            // epoch and the checkpoint fence for that case. The caller sees a pending slot,
            // which it can drop.
            let path = self.cdc_dir.join(MANIFEST_CURRENT_FILE);
            let absent = std::fs::read(&path)
                .map_err(Error::from)
                .and_then(|bytes| CdcManifest::decode(&bytes, &path))
                .is_ok_and(|disk| disk.slots.iter().all(|s| s.generation != slot.generation));
            if !absent {
                g.manifest = m;
            }
            return Err(e);
        }
        g.manifest = m;
        Ok(())
    }

    /// Called under the epoch retention interlock. Re-read acknowledgements so a
    /// concurrently advanced consumer is never expired by a stale GC plan.
    pub(crate) fn expire_view_slots(&self, epoch: u64, floor: u64) -> Result<usize> {
        let mut g = self.lock_inner();
        let mut m = g.manifest.clone();
        let mut count = 0;
        for s in &mut m.slots {
            if s.view_epoch == Some(epoch)
                && s.expired_at.is_none()
                && s.acked_commit_ts + 1 < floor
            {
                s.expired_at = Some(floor);
                count += 1;
            }
        }
        if count > 0 {
            self.write_manifest_checked(&mut m)?;
            g.manifest = m;
            self.notify_cv.notify_all();
        }
        Ok(count)
    }

    pub(crate) fn view_pin(&self, epoch: u64) -> Option<u64> {
        self.lock_inner()
            .manifest
            .slots
            .iter()
            .filter(|s| s.view_epoch == Some(epoch) && s.expired_at.is_none())
            .map(|s| s.acked_commit_ts)
            .min()
    }

    fn check_coverage(m: &CdcManifest, name: &str, next: u64) -> Result<()> {
        let floor = m
            .min_available_commit_ts
            .max(m.recording_complete_from)
            .max(m.reseed_through.saturating_add(1));
        if next < floor || m.pending_gap {
            return Err(Error::CdcSlotExpired {
                slot: name.into(),
                requested_ts: next,
                min_available_ts: floor,
            });
        }
        Ok(())
    }

    fn validate_slot<'a>(&self, guard: &'a CdcLogInner, handle: &CdcSlot) -> Result<&'a CdcSlot> {
        let slot = guard
            .manifest
            .slots
            .iter()
            .find(|s| s.name == handle.name && s.generation == handle.generation)
            .ok_or_else(|| Error::CdcStaleGeneration(handle.name.clone()))?;
        if slot.view_epoch != handle.view_epoch {
            return Err(Error::CdcStaleGeneration(handle.name.clone()));
        }
        if let Some(floor) = slot.expired_at {
            return Err(Error::CdcSlotExpired {
                slot: slot.name.clone(),
                requested_ts: slot.acked_commit_ts + 1,
                min_available_ts: floor,
            });
        }
        if slot.view_epoch.is_none() {
            Self::check_coverage(&guard.manifest, &slot.name, slot.acked_commit_ts + 1)?;
        }
        Ok(slot)
    }

    pub(crate) fn check_slot(&self, slot: &CdcSlot) -> Result<()> {
        self.validate_slot(&self.lock_inner(), slot).map(|_| ())
    }

    pub(crate) fn complete_bootstrap(&self, handle: &CdcSlot) -> Result<()> {
        let mut guard = self.lock_inner();
        if handle.view_epoch.is_none() {
            self.check_projection(&guard)?;
        }
        self.validate_slot(&guard, handle)?;
        if self.is_closed() {
            return Err(Error::CdcStaleGeneration(handle.name.clone()));
        }
        let mut candidate = guard.manifest.clone();
        candidate
            .slots
            .iter_mut()
            .find(|s| s.generation == handle.generation)
            .unwrap()
            .bootstrap_pending = false;
        self.write_manifest_checked(&mut candidate)?;
        guard.manifest = candidate;
        Ok(())
    }

    pub(crate) fn ack_slot(&self, handle: &CdcSlot, commit_ts: u64, delivered: u64) -> Result<()> {
        let mut guard = self.lock_inner();
        let slot = self.validate_slot(&guard, handle)?;
        if self.is_closed() {
            return Err(Error::CdcStaleGeneration(slot.name.clone()));
        }
        if slot.bootstrap_pending {
            return Err(Error::CdcBootstrapPending(slot.name.clone()));
        }
        if slot.acked_commit_ts == commit_ts {
            return Ok(());
        }
        if commit_ts < slot.acked_commit_ts || commit_ts != delivered {
            return Err(Error::CdcInvalidAck {
                slot: slot.name.clone(),
                requested: commit_ts,
                delivered,
            });
        }
        let mut candidate = guard.manifest.clone();
        candidate
            .slots
            .iter_mut()
            .find(|s| s.generation == handle.generation)
            .unwrap()
            .acked_commit_ts = commit_ts;
        if slot.view_epoch.is_some() {
            self.write_manifest_checked(&mut candidate)?;
            guard.manifest = candidate;
            return Ok(());
        }
        let plan = self.plan_gc(candidate, &guard.view_pins);
        self.commit_gc_plan_locked(&mut guard, plan)
    }

    pub(crate) fn drop_slot(&self, name: &str, generation: u64) -> Result<()> {
        let mut guard = self.lock_inner();
        let mut candidate = guard.manifest.clone();
        let pos = candidate
            .slots
            .iter()
            .position(|s| s.name == name)
            .ok_or_else(|| Error::CdcSlotNotFound(name.into()))?;
        if candidate.slots[pos].generation != generation {
            return Err(Error::CdcStaleGeneration(name.into()));
        }
        candidate.slots.remove(pos);
        if !self.config.enabled && candidate.slots.is_empty() && guard.view_pins.is_empty() {
            candidate.recording_complete_from = 0;
        }
        let plan = self.plan_gc(candidate, &guard.view_pins);
        let result = self.commit_gc_plan_locked(&mut guard, plan);
        self.notify_cv.notify_all();
        result
    }

    pub(crate) fn wait_slot(
        &self,
        slot: &CdcSlot,
        next: u64,
        deadline: Option<Instant>,
    ) -> Result<bool> {
        let mut guard = self.lock_inner();
        loop {
            self.validate_slot(&guard, slot)?;
            if self.is_closed() {
                return Ok(false);
            }
            if guard.appends_blocked || guard.observed_commit_ts.max(guard.last_commit_ts) >= next {
                return Ok(true);
            }
            if let Some(end) = deadline {
                let Some(left) = end.checked_duration_since(Instant::now()) else {
                    return Ok(false);
                };
                guard = self.notify_cv.wait_timeout(guard, left).unwrap().0;
            } else {
                guard = self.notify_cv.wait(guard).unwrap();
            }
        }
    }

    /// The published head and the last frame at or below it, sampled together. A reader that
    /// finds no frame in `next..=head` may certify the interval only if `last_frame < next`.
    pub(crate) fn slot_head(&self, slot: &CdcSlot, next: u64) -> Result<SlotHead> {
        let guard = self.lock_inner();
        self.validate_slot(&guard, slot)?;
        Self::check_coverage(&guard.manifest, &slot.name, next)?;
        self.check_projection(&guard)?;
        Ok(SlotHead {
            head: guard.last_commit_ts.max(guard.observed_commit_ts),
            last_frame: guard.last_commit_ts,
        })
    }

    fn check_projection(&self, guard: &CdcLogInner) -> Result<()> {
        if guard.appends_blocked {
            let cause = guard.degradation.as_ref();
            return Err(Error::CdcRepairRequired {
                at_commit_ts: cause.map_or(guard.last_commit_ts, |d| d.at_commit_ts),
                reason: cause.map_or_else(String::new, |d| d.reason.clone()),
            });
        }
        Ok(())
    }

    pub fn get_slot(&self, name: &str) -> Result<CdcSlot> {
        let guard = self.lock_inner();
        guard
            .manifest
            .slots
            .iter()
            .find(|s| s.name == name)
            .cloned()
            .ok_or_else(|| Error::CdcSlotNotFound(name.to_string()))
    }

    pub fn list_slots(&self) -> Vec<CdcSlot> {
        self.lock_inner().manifest.slots.clone()
    }

    #[cfg(test)]
    pub(crate) fn test_view_watermark(&self, id: ViewId) -> Option<u64> {
        self.lock_inner().view_pins.positions.get(&id).copied()
    }

    /// Where the next rotation creates its segment.
    #[cfg(test)]
    pub(crate) fn test_next_segment_path(&self) -> PathBuf {
        let next = self.lock_inner().manifest.next_seg_id;
        self.cdc_dir.join(segment_filename(next))
    }

    /// `(seed, checkpoint)` pins of `id`.
    #[cfg(test)]
    pub(crate) fn test_view_pins(&self, id: ViewId) -> (Option<u64>, Option<u64>) {
        let guard = self.lock_inner();
        let pins = &guard.view_pins;
        (
            pins.seeds.get(&id).copied(),
            pins.checkpoints.get(&id).copied(),
        )
    }

    /// Keep everything after `commit_ts` while a view seeded there is under construction.
    pub(crate) fn pin_view_seed(&self, view_id: ViewId, commit_ts: u64) {
        self.lock_inner().view_pins.seeds.insert(view_id, commit_ts);
    }

    pub(crate) fn release_view_seed(&self, view_id: ViewId) {
        let mut guard = self.lock_inner();
        guard.view_pins.seeds.remove(&view_id);
        let _ = self.reset_recording_floor_if_idle_locked(&mut guard);
    }

    /// Keep everything after `commit_ts`, the cut a reopen restores `view_id` at. Zero keeps
    /// everything, for a view whose checkpoint has not been read yet.
    pub(crate) fn pin_view_checkpoint(&self, view_id: ViewId, commit_ts: u64) {
        self.lock_inner()
            .view_pins
            .checkpoints
            .insert(view_id, commit_ts);
    }

    /// Delete sealed segments that no consumer needs any more, as a rotation does. On failure
    /// the history stays and the next rotation, flush or acknowledgement tries again.
    pub(crate) fn collect_garbage(&self) -> Result<()> {
        let mut guard = self.lock_inner();
        let plan = self.plan_gc_locked(&guard);
        if plan.to_unlink.is_empty() {
            return Ok(());
        }
        self.commit_gc_plan_locked(&mut guard, plan)
    }

    /// Register or advance how far an async view has consumed the log.
    pub fn update_view_watermark(&self, view_id: ViewId, commit_ts: u64) {
        let mut guard = self.lock_inner();
        // Deliberately does not touch `observed_commit_ts`: a watermark (a new view's seed, or
        // a worker's progress) is not commit activity, and raising the observed head from it
        // would let another async worker skip a lost frame below it (F-002).
        guard.view_pins.positions.insert(view_id, commit_ts);
    }

    /// Release everything kept for `view_id`.
    pub(crate) fn release_view(&self, view_id: ViewId) {
        let mut guard = self.lock_inner();
        guard.view_pins.seeds.remove(&view_id);
        guard.view_pins.positions.remove(&view_id);
        guard.view_pins.checkpoints.remove(&view_id);
        // A failed write leaves the cleared floor in the in-memory manifest, which the next
        // successful manifest write persists.
        let _ = self.reset_recording_floor_if_idle_locked(&mut guard);
    }

    /// Record a Stage-3 commit that emitted no CDC frame (e.g. read-only or cancelling deltas)
    /// and wake consumers waiting for verified progress.
    #[inline]
    pub(crate) fn note_empty_commit(&self, commit_ts: u64) {
        let mut guard = self.lock_inner();
        if commit_ts > guard.observed_commit_ts {
            guard.observed_commit_ts = commit_ts;
            self.notify_cv.notify_all();
        }
    }

    /// Snapshot the observed commit head together with the lost-frame range, atomically.
    ///
    /// An async worker samples this **before** a nonblocking read; if the read then reports
    /// the end of the readable frames, [`ObservedFrontier::resolve`] says how far it may
    /// advance without crossing a lost frame.
    pub(crate) fn observed_frontier(&self) -> ObservedFrontier {
        let guard = self.lock_inner();
        ObservedFrontier {
            head: guard.observed_commit_ts.max(guard.last_commit_ts),
            lost_frames: guard.lost_frames,
        }
    }

    /// Record that the logical CDC stream is no longer known to be complete, and block later
    /// live appends.
    ///
    /// The **first** degradation wins: later failures never overwrite the recorded cause, so the
    /// reason always names the earliest known gap. Cleared only by reopening the database.
    pub fn mark_degraded(&self, d: CdcDegradation) {
        self.mark_degraded_with_blocking(d, true);
    }

    /// Record a degradation, choosing explicitly whether live appends must be blocked.
    ///
    /// Blocking is warranted exactly when the frames behind the gap are **still in `wal.log`**
    /// and a reopen is expected to re-project them: appending past such a gap would advance
    /// `last_commit_ts` beyond them, and recovery only projects `commit_ts > cdc_last_ts`, so the
    /// gap would become permanent and silent (F-002). It is *not* warranted for an already
    /// acknowledged, unrecoverable gap -- a frame the projection loop deliberately skipped, with
    /// later frames already appended past it. Blocking there would make every subsequent commit
    /// report `CommittedWithDegradedCdc` for the rest of the session without protecting
    /// anything, which is the very "wedged database" failure mode this remediation removed.
    ///
    /// Every caller reports the frame of `d.at_commit_ts` as missing from the log, so that
    /// `commit_ts` is also recorded as a lost frame for tailing async workers (F-002).
    pub fn mark_degraded_with_blocking(&self, d: CdcDegradation, block_appends: bool) {
        let mut guard = self.lock_inner();
        Self::note_lost_frame_locked(&mut guard, d.at_commit_ts);
        self.notify_cv.notify_all();
        if guard.degradation.is_none() {
            guard.degradation = Some(d);
        }
        guard.appends_blocked |= block_appends;
    }

    /// Record a degradation raised *during this session* (a failed append, a dropped DDL frame,
    /// or a failed WAL-tail projection). Those always block later live appends: the frames
    /// behind the gap are still in `wal.log`, so appending past it would advance
    /// `last_commit_ts` beyond frames a reopen would otherwise re-project.
    fn mark_degraded_locked(guard: &mut CdcLogInner, d: CdcDegradation) {
        if guard.degradation.is_none() {
            guard.degradation = Some(d);
        }
        guard.appends_blocked = true;
    }

    /// The recorded degradation cause, if any.
    pub fn degradation(&self) -> Option<CdcDegradation> {
        self.lock_inner().degradation.clone()
    }

    #[inline]
    pub fn is_degraded(&self) -> bool {
        self.lock_inner().degradation.is_some()
    }

    /// Frame bytes appended through this handle, which retention never reduces.
    pub(crate) fn bytes_appended(&self) -> u64 {
        self.lock_inner().total_bytes_appended
    }

    /// Snapshot current operational statistics.
    pub fn stats(&self) -> CdcStats {
        let guard = self.lock_inner();
        let bytes_retained: u64 = guard.manifest.segments.iter().map(|s| s.byte_len).sum();
        let min_pinned_commit_ts = Self::pinned_commit_ts(&guard.manifest, &guard.view_pins);
        CdcStats {
            segments: guard.manifest.segments.len(),
            bytes_retained,
            last_commit_ts: guard.last_commit_ts,
            min_available_commit_ts: guard.manifest.min_available_commit_ts,
            min_pinned_commit_ts,
            total_batches_appended: guard.total_batches_appended,
            total_bytes_appended: guard.total_bytes_appended,
            segments_gc_deleted: guard.segments_gc_deleted,
            segments_gc_unlink_failures: guard.segments_gc_unlink_failures,
            degraded: guard.degradation.is_some(),
            degraded_retryable: guard.degradation.as_ref().is_some_and(|d| d.retryable),
        }
    }

    /// Mark the log closed and wake all threads blocked in `wait_for_commit_ts`.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        let _guard = self.lock_inner();
        self.notify_cv.notify_all();
    }

    #[inline]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// The minimum `commit_ts` pinned by a durable slot or a subscribed view, or `None` when
    /// **nothing** pins the log.
    ///
    /// `None` is a materially different state from "pinned at 0" and is reported as such through
    /// [`CdcStats::min_pinned_commit_ts`]: with no consumer, no `commit_ts` is protected at all.
    /// An ad-hoc [`crate::cdc::CdcReader`] (`Database::open_cdc_reader`) deliberately pins
    /// nothing -- that is what durable slots are for -- so it does not appear here.
    fn pinned_commit_ts(manifest: &CdcManifest, view_pins: &ViewPins) -> Option<u64> {
        manifest
            .slots
            .iter()
            .filter(|s| s.view_epoch.is_none())
            .map(|s| s.acked_commit_ts)
            .chain(view_pins.min())
            .min()
    }

    /// Persist `manifest` as `manifest.current`.
    ///
    /// Wraps `write_manifest_atomic` solely to give tests a one-shot fault injection point for
    /// the exact window F-014 is about: a GC whose manifest write fails must leave no trace.
    fn write_manifest_checked(&self, manifest: &mut CdcManifest) -> Result<()> {
        #[cfg(test)]
        {
            let hook = self.test_manifest_write_hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook()?;
            }
        }
        write_manifest_atomic(&self.cdc_dir, manifest)
    }

    /// Poison `inner` by panicking while it is held, so [`CdcLog::lock_inner`]'s recovery path
    /// can be driven deterministically (F-036).
    ///
    /// Panics by design -- callers wrap it in `std::panic::catch_unwind`. Private and
    /// `#[cfg(test)]`, like `CdcLog::test_fail_next_manifest_write` and
    /// `WalManager::test_write_hook`: poisoning a mutex is not something any caller should be
    /// able to ask for, and the behaviour it exercises needs no public surface.
    #[cfg(test)]
    pub(crate) fn test_poison_inner(&self) -> ! {
        let _guard = self.inner.lock().unwrap();
        panic!("deliberate test panic while holding CdcLog::inner");
    }

    /// Fail the next `manifest.current` write with `err`, once.
    #[cfg(test)]
    pub(crate) fn test_fail_next_manifest_write(&self, err: Error) {
        *self.test_manifest_write_hook.lock().unwrap() = Some(Box::new(move || Err(err)));
    }

    /// Compute GC against `manifest` -- a *candidate* that may already carry the caller's own
    /// staged changes -- without touching any live state.
    ///
    /// Returns the post-GC manifest plus the `seg_id`s to unlink.
    /// [`CdcLog::commit_gc_plan_locked`] is what makes the plan visible, and only once it is
    /// durable: this used to evict in place and persist afterwards, so a `write_manifest_atomic`
    /// failure left the eviction applied in memory (readers got spurious `CdcSlotExpired` for
    /// data still on disk) and dropped the unlink list, leaking `.clog` files until the next
    /// open (F-014).
    ///
    /// Scoped to GC's own mutations. `rotate_active_segment_locked` /
    /// `open_new_active_segment_locked` have already created a segment file and installed a
    /// writer by the time they call this, so their manifest changes are carried *into* the
    /// candidate and are deliberately not rolled back here -- they have filesystem side effects
    /// a manifest restore could not undo, and `CdcLog::open` reconciles them on the next open.
    ///
    /// **Deviation from the plan text, deliberate (F-034).** Both phases advance
    /// `min_available_commit_ts` to `removed.max_commit_ts + 1` rather than the plan's
    /// `next_oldest.min_commit_ts`. The two agree whenever segments are contiguous, but when
    /// the surviving history starts above the evicted segment's end -- a gap, e.g. after B4's
    /// truncated-tail reconciliation -- `next_oldest.min_commit_ts` would claim the log can
    /// serve timestamps inside that gap. `removed.max_commit_ts + 1` is the honest floor: it is
    /// exactly "everything at or below this is gone", which is what
    /// `create_slot` / [`CdcLog::segment_for_commit_ts`]'s `CdcSlotExpired` check needs. It is also monotonic (`max`), so a
    /// later eviction can never lower it. The plan's text is the stale side here.
    fn plan_gc(&self, mut manifest: CdcManifest, view_pins: &ViewPins) -> GcPlan {
        let mut to_unlink = Vec::new();

        // 1. Delete sealed segments that neither a slot nor a view needs any more.
        //
        // With no consumer at all, everything durably flushed is eligible: `CdcConfig::enabled`
        // defaults to `true`, so skipping this phase entirely (the old behaviour when
        // `pinned_commit_ts` was `None`) retained sealed segments up to the 4 GiB
        // `max_retention_bytes` cap on *every* database even though nothing read them (F-022).
        // The trade-off is deliberate: sealed history is reclaimed eagerly unless a durable slot
        // or a subscribed view pins it.
        let min_pinned =
            Self::pinned_commit_ts(&manifest, view_pins).unwrap_or(manifest.flushed_commit_ts);
        while let Some(first) = manifest.segments.first() {
            if first.sealed && first.max_commit_ts <= min_pinned {
                let removed = manifest.segments.remove(0);
                if removed.max_commit_ts > 0 {
                    manifest.min_available_commit_ts = manifest
                        .min_available_commit_ts
                        .max(removed.max_commit_ts + 1);
                }
                to_unlink.push(removed.seg_id);
            } else {
                break;
            }
        }

        // 2. Enforce `max_retention_bytes`: evict oldest sealed segments until within cap.
        let cap = self.config.max_retention_bytes as u64;
        loop {
            let retained: u64 = manifest.segments.iter().map(|s| s.byte_len).sum();
            if retained <= cap {
                break;
            }
            let Some(first) = manifest.segments.first() else {
                break;
            };
            if !first.sealed {
                // Never evict the currently active segment.
                break;
            }
            let removed = manifest.segments.remove(0);
            if removed.max_commit_ts > 0 {
                manifest.min_available_commit_ts = manifest
                    .min_available_commit_ts
                    .max(removed.max_commit_ts + 1);
            }
            to_unlink.push(removed.seg_id);
        }

        GcPlan {
            manifest,
            to_unlink,
        }
    }

    /// Plan GC against the live manifest exactly as it stands.
    fn plan_gc_locked(&self, guard: &CdcLogInner) -> GcPlan {
        self.plan_gc(guard.manifest.clone(), &guard.view_pins)
    }

    /// Persist a [`GcPlan`], then -- and only then -- make it visible and unlink its segments.
    ///
    /// On failure `guard.manifest` is exactly what it was and nothing has been unlinked, so the
    /// log keeps serving the data that is still on disk (F-014).
    fn commit_gc_plan_locked(&self, guard: &mut CdcLogInner, mut plan: GcPlan) -> Result<()> {
        self.write_manifest_checked(&mut plan.manifest)?;
        guard.manifest = plan.manifest;
        self.unlink_gc_segments_locked(guard, plan.to_unlink);
        Ok(())
    }

    /// Snapshot metadata needed by `CdcReader` to locate or refresh the segment containing
    /// `target_commit_ts`.
    pub(crate) fn segment_for_commit_ts(
        &self,
        target_commit_ts: u64,
        slot_name: Option<&str>,
    ) -> Result<Option<CdcSegmentMeta>> {
        let guard = self.lock_inner();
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
        let guard = self.lock_inner();
        guard
            .manifest
            .segments
            .iter()
            .find(|s| s.seg_id == seg_id)
            .cloned()
    }

    /// Block until `last_commit_ts >= target_commit_ts`, `self.is_closed()`, or `timeout` elapses.
    /// Returns `true` if new data may be available (`last_commit_ts >= target_commit_ts`).
    /// Wake all blocking CDC readers and async view workers immediately (e.g., on view drop).
    pub(crate) fn notify_waiters(&self) {
        let _guard = self.lock_inner();
        self.notify_cv.notify_all();
    }

    pub(crate) fn wait_for_observed_commit_ts_or_stop(
        &self,
        target_commit_ts: u64,
        timeout: Option<Duration>,
        stop: &AtomicBool,
    ) -> bool {
        let deadline = timeout.map(|d| Instant::now() + d);
        let mut guard = self.lock_inner();
        loop {
            if guard.observed_commit_ts.max(guard.last_commit_ts) >= target_commit_ts {
                return true;
            }
            if self.closed.load(Ordering::Acquire) || stop.load(Ordering::Acquire) {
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
                        return guard.observed_commit_ts.max(guard.last_commit_ts)
                            >= target_commit_ts;
                    }
                }
            }
        }
    }

    pub(crate) fn wait_for_commit_ts_or_stop(
        &self,
        target_commit_ts: u64,
        timeout: Option<Duration>,
        stop: &AtomicBool,
    ) -> bool {
        let deadline = timeout.map(|d| Instant::now() + d);
        let mut guard = self.lock_inner();
        loop {
            if guard.last_commit_ts >= target_commit_ts {
                return true;
            }
            if self.closed.load(Ordering::Acquire) || stop.load(Ordering::Acquire) {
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

/// Every `seg_*.clog` **regular file** in `cdc_dir`, as `(seg_id, path)` sorted by `seg_id`.
///
/// A directory (or anything else) that merely parses as a segment filename is ignored: it is
/// not a segment, and treating it as one would let it stand in for real history.
fn segment_files_on_disk(cdc_dir: &Path) -> Result<Vec<(u64, PathBuf)>> {
    let mut out: Vec<(u64, PathBuf)> = Vec::new();
    for entry in std::fs::read_dir(cdc_dir)? {
        let entry = entry?;
        let Some(seg_id) = entry.file_name().to_str().and_then(parse_segment_filename) else {
            continue;
        };
        let path = entry.path();
        if std::fs::metadata(&path).is_ok_and(|md| md.is_file()) {
            out.push((seg_id, path));
        }
    }
    out.sort_unstable_by_key(|(seg_id, _)| *seg_id);
    Ok(out)
}

/// Highest `seg_id` among the `seg_*.clog` files in `cdc_dir`, if any.
fn highest_segment_id_on_disk(cdc_dir: &Path) -> Result<Option<u64>> {
    Ok(segment_files_on_disk(cdc_dir)?.last().map(|(id, _)| *id))
}

/// Rebuild a manifest by scanning every parseable `seg_*.clog` in `cdc_dir` in `seg_id` order.
///
/// Used when neither `manifest.current` nor any `manifest.*.tmp` could be verified: the segment
/// files are then the authoritative record and **must not** be deleted (F-006). Each file's
/// bounds are re-derived by [`sanitize_active_segment`], which reads a sealed segment's footer
/// and rescans an unsealed one; a file that cannot be verified is left on disk untouched rather
/// than adopted or unlinked, so an operator can still inspect it.
///
/// Returns `Ok(None)` when the directory holds no parseable segment file at all -- a brand-new
/// or fully wiped `cdc/`, where `CdcManifest::initial()` is the correct state rather than a
/// reconstruction. Durable slot state cannot be recovered from segment files, so the rebuilt
/// manifest has no slots; the caller records that loss as a non-retryable `CdcDegradation`.
fn rebuild_manifest_from_segments(cdc_dir: &Path) -> Result<Option<CdcManifest>> {
    let files = segment_files_on_disk(cdc_dir)?;
    let Some((highest_seg_id, _)) = files.last() else {
        return Ok(None);
    };

    let mut manifest = CdcManifest::initial();
    manifest.pending_gap = true;
    // Past the highest id *present*, not merely the highest recovered: an id whose file this
    // scan could not verify must never be reused, or a rotation would overwrite it -- and
    // keeping `next_seg_id` above every existing file is also what stops the orphan sweep from
    // treating those files as crashed-mid-rotation leftovers.
    manifest.next_seg_id = highest_seg_id.saturating_add(1);
    let mut prev_max_ts = 0u64;
    for (seg_id, path) in files {
        let Ok(info) = sanitize_active_segment(&path, seg_id, prev_max_ts) else {
            continue;
        };
        if info.frame_count == 0 {
            continue;
        }
        prev_max_ts = info.max_commit_ts;
        manifest.segments.push(CdcSegmentMeta {
            seg_id,
            min_commit_ts: info.min_commit_ts,
            max_commit_ts: info.max_commit_ts,
            data_end_offset: info.data_end_offset,
            byte_len: info.byte_len,
            frame_count: info.frame_count,
            sealed: info.sealed,
        });
    }
    manifest.flushed_commit_ts = manifest.segments.last().map_or(0, |seg| seg.max_commit_ts);
    // `min_available_commit_ts` records history pruned by GC. Segment 1 still being present
    // proves nothing was pruned from the start; otherwise the oldest surviving frame is the
    // honest lower bound, so a read below it reports `CdcSlotExpired` instead of silently
    // starting late.
    manifest.min_available_commit_ts = match manifest.segments.first() {
        Some(first) if first.seg_id > 1 => first.min_commit_ts,
        _ => 0,
    };
    Ok(Some(manifest))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::cdc::segment::SegmentReader;

    /// Regression for the unsealed-segment pile-up (F-013): a failed `seal_and_sync` during
    /// rotation left an earlier segment unsealed behind a newer one. `CdcLog::open` only ever
    /// sanitized the *last* segment, so the earlier one's torn tail was never truncated and
    /// `plan_gc_locked` phase 2 -- which stops at the first unsealed segment -- could never
    /// enforce `max_retention_bytes` again. Open must now sanitize and seal every unsealed
    /// segment but the last.
    #[test]
    fn open_seals_every_unsealed_segment_but_the_last_and_unblocks_retention_gc() {
        let dir = std::env::temp_dir()
            .join(format!("fdb_cdc_two_unsealed_{}", std::process::id()))
            .join("cdc");
        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
        std::fs::create_dir_all(&dir).unwrap();

        // Segment 1: four frames plus a torn tail, left unsealed (the failed-rotation state).
        let seg1_path = dir.join(segment_filename(1));
        let mut w1 = SegmentWriter::create(seg1_path.clone(), 1, 1).unwrap();
        for ts in 1..=4u64 {
            w1.append_frame(ts, TxnId(ts), &[7u8; 256]).unwrap();
        }
        w1.sync_data().unwrap();
        let seg1_end = w1.write_offset();
        drop(w1);
        {
            use std::io::Write;
            let mut f = std::fs::OpenOptions::new()
                .append(true)
                .open(&seg1_path)
                .unwrap();
            f.write_all(b"CFRM torn partial frame").unwrap();
            f.sync_data().unwrap();
        }

        // Segment 2: the live active segment appended *behind* the unsealed segment 1.
        let seg2_path = dir.join(segment_filename(2));
        let mut w2 = SegmentWriter::create(seg2_path, 2, 5).unwrap();
        for ts in 5..=8u64 {
            w2.append_frame(ts, TxnId(ts), &[9u8; 256]).unwrap();
        }
        w2.sync_data().unwrap();
        let seg2_end = w2.write_offset();
        drop(w2);

        let mut manifest = CdcManifest::initial();
        manifest.next_seg_id = 3;
        manifest.flushed_commit_ts = 8;
        manifest.segments = vec![
            CdcSegmentMeta {
                seg_id: 1,
                min_commit_ts: 1,
                max_commit_ts: 4,
                data_end_offset: seg1_end,
                byte_len: seg1_end,
                frame_count: 4,
                sealed: false,
            },
            CdcSegmentMeta {
                seg_id: 2,
                min_commit_ts: 5,
                max_commit_ts: 8,
                data_end_offset: seg2_end,
                byte_len: seg2_end,
                frame_count: 4,
                sealed: false,
            },
        ];
        write_manifest_atomic(&dir, &mut manifest).unwrap();

        // A retention cap that only one segment fits under.
        let config = CdcConfig {
            segment_size_bytes: 512,
            max_retention_bytes: (seg2_end + 512) as usize,
            ..CdcConfig::default()
        };
        let log = CdcLog::open(dir.clone(), config).unwrap();

        {
            let guard = log.lock_inner();
            let unsealed: Vec<u64> = guard
                .manifest
                .segments
                .iter()
                .filter(|s| !s.sealed)
                .map(|s| s.seg_id)
                .collect();
            assert_eq!(
                unsealed,
                vec![2],
                "only the final segment may stay the live active writer"
            );
            let seg1 = guard
                .manifest
                .segments
                .iter()
                .find(|s| s.seg_id == 1)
                .unwrap();
            assert_eq!(
                seg1.data_end_offset, seg1_end,
                "segment 1's torn tail was not truncated"
            );
            assert!(
                seg1.byte_len > seg1_end,
                "segment 1 must carry a real sparse index + footer, not just a sealed flag"
            );
            assert_eq!(seg1.max_commit_ts, 4);
            assert_eq!(seg1.frame_count, 4);
            assert!(guard.active_writer.is_some());
            assert_eq!(guard.active_writer.as_ref().unwrap().seg_id(), 2);
        }
        assert_eq!(log.last_commit_ts(), 8);
        assert!(!log.is_degraded(), "a completed seal is not a gap");

        // The sealed segment is genuinely readable through the sealed footer/index path.
        let mut reader = SegmentReader::open(seg1_path, 1, true, seg1_end).unwrap();
        assert!(reader.is_sealed());
        let mut seen = Vec::new();
        while let Some(frame) = reader.next_frame().unwrap() {
            seen.push(frame.commit_ts);
        }
        assert_eq!(seen, vec![1, 2, 3, 4]);
        drop(reader);

        // With segment 1 sealed, phase 2 of `plan_gc_locked` can finally evict it.
        let before = log.stats();
        assert_eq!(before.segments, 2);
        assert!(before.bytes_retained > log.config.max_retention_bytes as u64);
        log.flush_and_sync().unwrap();
        let after = log.stats();
        assert_eq!(
            after.segments, 1,
            "max_retention_bytes could not evict the stalled segment"
        );
        assert!(after.bytes_retained <= log.config.max_retention_bytes as u64);
        assert_eq!(after.min_available_commit_ts, 5);
        assert_eq!(after.segments_gc_deleted, 1);
        assert!(!dir.join(segment_filename(1)).exists());
        assert_eq!(
            segment_files_on_disk(&dir),
            vec![2],
            "the GC'd segment must be gone from the directory itself"
        );

        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
    }

    /// Sorted `seg_id`s of the `seg_*.clog` files actually present in `dir`.
    fn segment_files_on_disk(dir: &std::path::Path) -> Vec<u64> {
        let mut ids: Vec<u64> = std::fs::read_dir(dir)
            .unwrap()
            .flatten()
            .filter_map(|e| e.file_name().to_str().and_then(parse_segment_filename))
            .collect();
        ids.sort_unstable();
        ids
    }

    /// F-006: restricting the orphan sweep must not disable it. A crashed-mid-rotation file
    /// (`seg_id >= next_seg_id`, header only) is still unlinked, and so is a frameless
    /// unreferenced leftover -- but an unreferenced file that still holds valid frames now
    /// survives, where pre-fix every unreferenced segment was deleted unconditionally.
    #[test]
    fn open_sweeps_dead_orphan_segments_but_never_one_holding_valid_frames() {
        let dir = std::env::temp_dir()
            .join(format!("fdb_cdc_orphan_sweep_{}", std::process::id()))
            .join("cdc");
        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
        std::fs::create_dir_all(&dir).unwrap();

        // Segment 1: real frames, but *not* referenced by the manifest (e.g. the manifest was
        // recovered from an older copy). Its data must survive.
        let mut w1 = SegmentWriter::create(dir.join(segment_filename(1)), 1, 1).unwrap();
        for ts in 1..=3u64 {
            w1.append_frame(ts, TxnId(ts), &[1u8; 64]).unwrap();
        }
        w1.sync_data().unwrap();
        drop(w1);

        // Segment 2: the referenced active segment.
        let mut w2 = SegmentWriter::create(dir.join(segment_filename(2)), 2, 4).unwrap();
        for ts in 4..=5u64 {
            w2.append_frame(ts, TxnId(ts), &[2u8; 64]).unwrap();
        }
        w2.sync_data().unwrap();
        let seg2_end = w2.write_offset();
        drop(w2);

        // Segment 3: `seg_id >= next_seg_id`, header only -- a genuine crash mid-rotation.
        drop(SegmentWriter::create(dir.join(segment_filename(3)), 3, 6).unwrap());
        // Segment 9: unreferenced and far past `next_seg_id`, also header only.
        drop(SegmentWriter::create(dir.join(segment_filename(9)), 9, 9).unwrap());

        let mut manifest = CdcManifest::initial();
        manifest.next_seg_id = 3;
        manifest.flushed_commit_ts = 5;
        manifest.segments = vec![CdcSegmentMeta {
            seg_id: 2,
            min_commit_ts: 4,
            max_commit_ts: 5,
            data_end_offset: seg2_end,
            byte_len: seg2_end,
            frame_count: 2,
            sealed: false,
        }];
        write_manifest_atomic(&dir, &mut manifest).unwrap();

        let log = CdcLog::open(dir.clone(), CdcConfig::default()).unwrap();
        assert_eq!(
            segment_files_on_disk(&dir),
            vec![1, 2],
            "the sweep must unlink the frameless mid-rotation orphans and keep the rest"
        );
        assert_eq!(log.last_commit_ts(), 5);
        {
            let guard = log.lock_inner();
            assert_eq!(guard.active_writer.as_ref().unwrap().seg_id(), 2);
        }

        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
    }

    /// F-026: a referenced segment file that is missing (or too short to hold its header) is a
    /// truncated tail, so `CdcLog::open` reconciles it instead of failing. Every meta from the
    /// hole onwards is dropped and `last_commit_ts` falls back to the surviving prefix.
    #[test]
    fn open_drops_the_meta_tail_behind_a_missing_segment_instead_of_failing() {
        let dir = std::env::temp_dir()
            .join(format!("fdb_cdc_hole_tail_{}", std::process::id()))
            .join("cdc");
        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
        std::fs::create_dir_all(&dir).unwrap();

        // Segment 1 survives; segment 2 is zero-length; segment 3 is intact but sits *behind*
        // the hole, so its meta must be dropped too.
        let mut w1 = SegmentWriter::create(dir.join(segment_filename(1)), 1, 1).unwrap();
        w1.append_frame(1, TxnId(1), &[1u8; 32]).unwrap();
        w1.append_frame(2, TxnId(2), &[1u8; 32]).unwrap();
        w1.sync_data().unwrap();
        let (seg1_data_end, seg1_len) = w1.seal_and_sync().unwrap();
        drop(w1);

        let mut w2 = SegmentWriter::create(dir.join(segment_filename(2)), 2, 3).unwrap();
        w2.append_frame(3, TxnId(3), &[2u8; 32]).unwrap();
        w2.sync_data().unwrap();
        let (seg2_data_end, seg2_len) = w2.seal_and_sync().unwrap();
        drop(w2);

        let mut w3 = SegmentWriter::create(dir.join(segment_filename(3)), 3, 4).unwrap();
        w3.append_frame(4, TxnId(4), &[3u8; 32]).unwrap();
        w3.sync_data().unwrap();
        let seg3_end = w3.write_offset();
        drop(w3);

        let mut manifest = CdcManifest::initial();
        manifest.next_seg_id = 4;
        manifest.flushed_commit_ts = 4;
        manifest.segments = vec![
            CdcSegmentMeta {
                seg_id: 1,
                min_commit_ts: 1,
                max_commit_ts: 2,
                data_end_offset: seg1_data_end,
                byte_len: seg1_len,
                frame_count: 2,
                sealed: true,
            },
            CdcSegmentMeta {
                seg_id: 2,
                min_commit_ts: 3,
                max_commit_ts: 3,
                data_end_offset: seg2_data_end,
                byte_len: seg2_len,
                frame_count: 1,
                sealed: true,
            },
            CdcSegmentMeta {
                seg_id: 3,
                min_commit_ts: 4,
                max_commit_ts: 4,
                data_end_offset: seg3_end,
                byte_len: seg3_end,
                frame_count: 1,
                sealed: false,
            },
        ];
        write_manifest_atomic(&dir, &mut manifest).unwrap();

        // Zero-length segment 2: present but without even a header.
        std::fs::OpenOptions::new()
            .write(true)
            .open(dir.join(segment_filename(2)))
            .unwrap()
            .set_len(0)
            .unwrap();

        // Pre-fix `sanitize_active_segment` made this a fatal `CdcCorrupt` out of `open`.
        let log = CdcLog::open(dir.clone(), CdcConfig::default()).unwrap();
        {
            let guard = log.lock_inner();
            let kept: Vec<u64> = guard.manifest.segments.iter().map(|s| s.seg_id).collect();
            assert_eq!(
                kept,
                vec![1],
                "every meta from the hole onwards must be dropped"
            );
            assert_eq!(guard.manifest.flushed_commit_ts, 2);
            assert!(
                !guard.appends_blocked,
                "a permanent open-path gap must not wedge the log read-only"
            );
        }
        assert_eq!(log.last_commit_ts(), 2);
        let degradation = log
            .degradation()
            .expect("the dropped tail must be reported");
        assert!(!degradation.retryable);
        assert_eq!(degradation.at_commit_ts, 3);
        assert!(
            degradation.reason.contains("truncated tail"),
            "{}",
            degradation.reason
        );
        assert!(degradation.reason.contains('2'), "{}", degradation.reason);
        // Segment 3's file still holds its only copy of commit_ts 4, so it must not be deleted.
        assert!(
            dir.join(segment_filename(3)).exists(),
            "a dropped-but-intact segment file must never be unlinked"
        );

        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
    }

    /// Builds a CDC log on disk with two segments (`commit_ts` 1..=4 and 5..=8), both written
    /// unsealed so `CdcLog::open` seals segment 1 and keeps segment 2 as the live active writer.
    fn open_log_with_one_sealed_segment(dir: &std::path::Path) -> CdcLog {
        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
        std::fs::create_dir_all(dir).unwrap();

        let mut ends = Vec::new();
        for (seg_id, range) in [(1u64, 1..=4u64), (2u64, 5..=8u64)] {
            let mut w =
                SegmentWriter::create(dir.join(segment_filename(seg_id)), seg_id, *range.start())
                    .unwrap();
            for ts in range {
                w.append_frame(ts, TxnId(ts), &[3u8; 128]).unwrap();
            }
            w.sync_data().unwrap();
            ends.push(w.write_offset());
            drop(w);
        }

        let mut manifest = CdcManifest::initial();
        manifest.next_seg_id = 3;
        manifest.flushed_commit_ts = 8;
        manifest.segments = vec![
            CdcSegmentMeta {
                seg_id: 1,
                min_commit_ts: 1,
                max_commit_ts: 4,
                data_end_offset: ends[0],
                byte_len: ends[0],
                frame_count: 4,
                sealed: false,
            },
            CdcSegmentMeta {
                seg_id: 2,
                min_commit_ts: 5,
                max_commit_ts: 8,
                data_end_offset: ends[1],
                byte_len: ends[1],
                frame_count: 4,
                sealed: false,
            },
        ];
        write_manifest_atomic(dir, &mut manifest).unwrap();
        CdcLog::open(dir.to_path_buf(), CdcConfig::default()).unwrap()
    }

    fn test_slot(acked_commit_ts: u64) -> CdcSlot {
        CdcSlot {
            name: "c".into(),
            generation: 0,
            acked_commit_ts,
            subscription: crate::CdcSubscription::AllTables,
            view_epoch: None,
            expired_at: None,
            definition: Vec::new(),
            schemas: vec![],
            bootstrap_pending: false,
        }
    }

    /// Regression for F-014: segment GC used to evict from the in-memory manifest and persist
    /// afterwards, so a failed `manifest.current` write left the eviction applied in memory --
    /// readers got spurious `CdcSlotExpired` for data still on disk -- and the `to_unlink` list
    /// was dropped, leaking `.clog` files until the next open. GC is now planned against a
    /// candidate and committed only once durable.
    #[test]
    fn a_failed_manifest_write_leaves_segment_gc_with_no_visible_effect() {
        let dir = std::env::temp_dir()
            .join(format!("fdb_cdc_gc_rollback_{}", std::process::id()))
            .join("cdc");
        let log = open_log_with_one_sealed_segment(&dir);
        let slot = log.create_slot_acked(test_slot(0), 0).unwrap();

        let before = log.stats();
        assert_eq!(before.segments, 2);
        assert_eq!(before.min_available_commit_ts, 1);
        assert_eq!(
            before.min_pinned_commit_ts,
            Some(0),
            "slot acked at 0 pins 1"
        );

        // Acking past sealed segment 1 would evict it; the manifest write fails instead.
        log.test_fail_next_manifest_write(Error::Io(std::io::Error::other("injected")));
        let err = log
            .ack_slot(&slot, 4, 4)
            .expect_err("the injected manifest write failure must surface");
        assert!(matches!(err, Error::Io(_)), "{err:?}");

        let after = log.stats();
        assert_eq!(
            after.segments, before.segments,
            "a failed manifest write must not evict a segment in memory"
        );
        assert_eq!(
            after.min_available_commit_ts, before.min_available_commit_ts,
            "min_available_commit_ts must not advance over data still on disk"
        );
        assert_eq!(
            after.min_pinned_commit_ts, before.min_pinned_commit_ts,
            "an ack that could not be persisted must not be visible either"
        );
        assert_eq!(
            after.segments_gc_deleted, before.segments_gc_deleted,
            "nothing may be unlinked when the manifest write failed"
        );
        for seg_id in [1u64, 2] {
            assert!(
                dir.join(segment_filename(seg_id)).exists(),
                "segment {seg_id} must still be on disk"
            );
        }

        // The exact F-014 symptom: a reader at the unchanged watermark must still be served,
        // not told its data expired while the segment holding it sits on disk.
        let located = log
            .segment_for_commit_ts(1, None)
            .expect("commit_ts 1 must not report as expired")
            .expect("the segment holding commit_ts 1 is still in the manifest");
        assert_eq!(located.seg_id, 1);
        let log = Arc::new(log);
        crate::cdc::reader::CdcReader::new(Arc::clone(&log), 1, None, None)
            .expect("a reader at the unchanged watermark must still open");

        // Retried without the fault, the same ack now applies and evicts segment 1.
        log.ack_slot(&slot, 4, 4).unwrap();
        let retried = log.stats();
        assert_eq!(retried.segments, 1);
        assert_eq!(retried.min_available_commit_ts, 5);
        assert!(!dir.join(segment_filename(1)).exists());

        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
    }

    /// Regression for F-022: when CDC recording is enabled, phase-1 GC must reclaim sealed
    /// segments that have no pinning consumer. `stats()` must report no pinned timestamp.
    #[test]
    fn with_no_consumer_sealed_segments_are_reclaimed_instead_of_retained_to_the_cap() {
        let dir = std::env::temp_dir()
            .join(format!("fdb_cdc_unpinned_gc_{}", std::process::id()))
            .join("cdc");
        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
        let cfg = CdcConfig {
            enabled: true,
            // Small enough that every append rotates, and a 4 GiB retention cap that this test
            // can never reach -- so phase 1 is provably what reclaims the segments.
            segment_size_bytes: 512,
            ..CdcConfig::default()
        };
        let log = CdcLog::open(dir.clone(), cfg).unwrap();

        assert_eq!(
            log.stats().min_pinned_commit_ts,
            None,
            "no slot and no view means nothing is pinned -- not 'pinned at 0'"
        );

        for ts in 1..=40u64 {
            log.append_committed(ts, TxnId(ts), &[9u8; 256]).unwrap();
            log.flush_and_sync().unwrap();
        }

        let stats = log.stats();
        assert!(
            stats.bytes_retained < 4 * 1024,
            "an unpinned log must not accumulate: retained {} bytes in {} segments",
            stats.bytes_retained,
            stats.segments
        );
        assert!(
            stats.segments_gc_deleted > 10,
            "phase-1 GC must reclaim sealed segments: only {} deleted",
            stats.segments_gc_deleted
        );
        assert_eq!(stats.segments_gc_unlink_failures, 0);
        assert!(
            stats.bytes_retained < log.config.max_retention_bytes as u64 / 1024,
            "this must not be the retention cap doing the work"
        );

        // A slot makes the pin explicit and observable.
        log.create_slot_acked(
            test_slot(stats.min_available_commit_ts - 1),
            stats.min_available_commit_ts - 1,
        )
        .unwrap();
        assert_eq!(
            log.stats().min_pinned_commit_ts,
            Some(stats.min_available_commit_ts - 1),
            "a slot pins exactly its acked watermark"
        );

        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
    }

    /// Regression for F-012 guard A: `segment_for_commit_ts` keeps returning the same segment
    /// while the reader's `next_commit_ts` cannot advance, so a sealed segment whose recorded
    /// `max_commit_ts` overstates its readable frames made `next_raw_frame` re-open the same
    /// file forever -- hanging even the *non-blocking* `next_batch()`.
    #[test]
    fn a_segment_overstating_its_max_commit_ts_fails_instead_of_reopening_forever() {
        let dir = std::env::temp_dir()
            .join(format!("fdb_cdc_seg_overstate_{}", std::process::id()))
            .join("cdc");
        let log = Arc::new(open_log_with_one_sealed_segment(&dir));
        assert!(
            log.segment_meta(1).expect("segment 1 must exist").sealed,
            "open must have sealed segment 1"
        );

        // Segment 1 really holds commit_ts 1..=4; claim it reaches 100.
        log.test_set_segment_max_commit_ts(1, 100);

        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let mut reader = crate::cdc::reader::CdcReader::new(log, 50, None, None).unwrap();
            tx.send(reader.next_batch()).unwrap();
        });
        let result = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("next_batch must return instead of re-opening segment 1 forever");
        worker.join().unwrap();

        match result {
            Err(Error::CdcCorrupt { reason, .. }) => {
                assert!(reason.contains("max_commit_ts 100"), "{reason}");
                assert!(reason.contains("commit_ts 50"), "{reason}");
            }
            other => panic!("expected CdcCorrupt, got {other:?}"),
        }

        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
    }

    /// Regression for F-012 guard B: `wait_for_commit_ts` returns `true` immediately once
    /// `last_commit_ts` reaches the target, so a watermark that overstates the readable frames
    /// turned `next_batch_blocking` into a 100%-CPU spin -- unbounded with `timeout: None`, and
    /// with a timeout it burned the full budget and then misreported the gap as `Ok(None)`.
    #[test]
    fn an_overstated_watermark_fails_instead_of_spinning_until_the_timeout() {
        let dir = std::env::temp_dir()
            .join(format!(
                "fdb_cdc_watermark_overstate_{}",
                std::process::id()
            ))
            .join("cdc");
        let log = Arc::new(open_log_with_one_sealed_segment(&dir));

        // Segment metas stay honest (max 8); only the watermark lies.
        log.test_set_last_commit_ts(100);

        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            // Positioned at the live end: nothing is readable at or after commit_ts 9.
            let mut reader = crate::cdc::reader::CdcReader::new(log, 9, None, None).unwrap();
            let started = Instant::now();
            let outcome = reader.next_batch_blocking(Some(Duration::from_millis(200)));
            tx.send((outcome, started.elapsed())).unwrap();
        });
        let (result, elapsed) = rx
            .recv_timeout(Duration::from_secs(5))
            .expect("next_batch_blocking must return instead of spinning");
        worker.join().unwrap();

        match result {
            Err(Error::CdcCorrupt { reason, .. }) => {
                assert!(reason.contains("last_commit_ts 100"), "{reason}");
                assert!(reason.contains("commit_ts 9"), "{reason}");
            }
            other => panic!("expected CdcCorrupt, got {other:?}"),
        }
        assert!(
            elapsed < Duration::from_millis(150),
            "must fail fast rather than spin for the whole 200ms timeout, took {elapsed:?}"
        );

        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
    }

    fn a4_log_dir(label: &str) -> std::path::PathBuf {
        let dir = std::env::temp_dir()
            .join(format!("fdb_cdc_a4_{label}_{}", std::process::id()))
            .join("cdc");
        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Segments ever opened; rotation is the only thing that advances it after the first.
    fn segments_opened(log: &CdcLog) -> u64 {
        log.lock_inner().manifest.next_seg_id
    }

    /// A4: segment rotation (seal, fsyncs, manifest write, GC) happens in `prepare_append`,
    /// before Stage 1, so a ticketed Stage 3 append never rotates, even when its frame would
    /// overflow the active segment.
    #[test]
    fn ticketed_appends_never_rotate_because_prepare_append_rotates_first() {
        let dir = a4_log_dir("ticket_rotation");
        let config = CdcConfig {
            enabled: true,
            segment_size_bytes: 512,
            ..CdcConfig::default()
        };
        let log = CdcLog::open(dir.clone(), config).unwrap();
        let payload = [5u8; 300];
        for ts in 1..=6u64 {
            let ticket = log.prepare_append(payload.len());
            assert!(
                log.test_reserved_bytes() > 0,
                "commit {ts} reserved no space"
            );
            let segments = segments_opened(&log);
            log.append_committed_ticketed(ts, TxnId(ts), &payload, &ticket)
                .unwrap();
            assert_eq!(
                segments_opened(&log),
                segments,
                "the Stage 3 append of commit {ts} rotated the active segment"
            );
            assert_eq!(
                log.test_reserved_bytes(),
                0,
                "the append consumed the promise"
            );
            drop(ticket);
        }
        assert!(
            segments_opened(&log) >= 6,
            "300-byte frames in 512-byte segments must have rotated in prepare_append"
        );
        assert_eq!(log.lock_inner().last_commit_ts, 6);
        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
    }

    /// A4: an aborted commit drops its ticket unconsumed; the promised space is withdrawn so it
    /// cannot force later rotations.
    #[test]
    fn dropping_an_unconsumed_append_ticket_releases_its_reservation() {
        let dir = a4_log_dir("ticket_release");
        let config = CdcConfig {
            enabled: true,
            ..CdcConfig::default()
        };
        let log = CdcLog::open(dir.clone(), config).unwrap();
        let a = log.prepare_append(100);
        let b = log.prepare_append(200);
        let both = log.test_reserved_bytes();
        assert!(both > 0);
        drop(a);
        assert!(log.test_reserved_bytes() < both);
        drop(b);
        assert_eq!(log.test_reserved_bytes(), 0);
        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
    }

    /// A4 (`recording_complete_since` reopen gap): the arming floor is persisted in the
    /// manifest, so a reopen before the first frame still treats a frameless commit right after
    /// the arm point as available history.
    #[test]
    fn recording_floor_survives_reopen_before_the_first_frame() {
        let dir = a4_log_dir("floor_reopen");
        let config = CdcConfig {
            enabled: true,
            ..CdcConfig::default()
        };
        {
            let log = CdcLog::open(dir.clone(), config.clone()).unwrap();
            log.note_recording_armed_at(5).unwrap();
            assert_eq!(log.test_recording_floor(), 6);
            assert_eq!(log.history_available_from(7), 6);
        }
        let log = CdcLog::open(dir.clone(), config.clone()).unwrap();
        assert_eq!(
            log.test_recording_floor(),
            6,
            "the floor was lost on reopen"
        );
        // Commit 6 was frameless; the first frame is commit 7.
        log.append_committed(7, TxnId(7), &[1u8; 16]).unwrap();
        assert_eq!(log.min_available_commit_ts(), 6);
        drop(log);

        // With recording off, no slots and no views, recovery clears the floor: this session's
        // commits may carry deltas without frames. A durable view keeps it.
        let off = CdcConfig {
            enabled: false,
            ..CdcConfig::default()
        };
        let dir2 = a4_log_dir("floor_cleared");
        {
            let log = CdcLog::open(dir2.clone(), config).unwrap();
            log.note_recording_armed_at(3).unwrap();
        }
        let log = CdcLog::open(dir2.clone(), off).unwrap();
        log.pin_view_checkpoint(ViewId(1), 0);
        log.discard_after(3).unwrap();
        assert_eq!(log.test_recording_floor(), 4);
        log.pin_view_seed(ViewId(1), 3);
        log.update_view_watermark(ViewId(1), 3);
        log.release_view_seed(ViewId(1));
        assert_eq!(log.test_recording_floor(), 4);
        log.release_view(ViewId(1));
        assert_eq!(log.test_recording_floor(), 0);
        drop(log);
        {
            let log = CdcLog::open(
                dir2.clone(),
                CdcConfig {
                    enabled: true,
                    ..CdcConfig::default()
                },
            )
            .unwrap();
            log.note_recording_armed_at(3).unwrap();
        }
        let log = CdcLog::open(
            dir2.clone(),
            CdcConfig {
                enabled: false,
                ..CdcConfig::default()
            },
        )
        .unwrap();
        log.discard_after(3).unwrap();
        assert_eq!(log.test_recording_floor(), 0);
        drop(log);
        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
        let _ = std::fs::remove_dir_all(dir2.parent().unwrap());
    }

    fn injected() -> Error {
        Error::Io(std::io::Error::other("injected"))
    }

    /// Generations key destination receipts, so none may be handed out twice: not after a create
    /// whose manifest write failed, not after DROP, and not after losing the manifest.
    #[test]
    fn slot_generations_are_never_reused_across_failed_creates_and_manifest_loss() {
        let dir = a4_log_dir("generations");
        let log = CdcLog::open(dir.clone(), CdcConfig::default()).unwrap();
        log.test_fail_next_manifest_write(injected());
        assert!(matches!(
            log.create_slot_acked(test_slot(0), 0),
            Err(Error::Io(_))
        ));
        assert!(log.list_slots().is_empty(), "a failed create is invisible");
        assert!(!log.should_record());
        let second = log.create_slot_acked(test_slot(0), 0).unwrap();
        assert_eq!(second.generation, 2, "the failed attempt used generation 1");
        log.append_committed(1, TxnId(1), &[1u8; 16]).unwrap();

        // A failed DROP leaves the slot in place, and a failed completion leaves it pending.
        log.test_fail_next_manifest_write(injected());
        assert!(log.drop_slot("c", 2).is_err());
        assert_eq!(log.get_slot("c").unwrap(), second);
        log.drop_slot("c", 2).unwrap();
        let mut pending = test_slot(1);
        pending.bootstrap_pending = true;
        let third = log.create_slot_acked(pending, 1).unwrap();
        assert_eq!(third.generation, 3);
        log.test_fail_next_manifest_write(injected());
        assert!(log.complete_bootstrap(&third).is_err());
        assert!(log.get_slot("c").unwrap().bootstrap_pending);
        log.complete_bootstrap(&third).unwrap();
        assert!(!log.get_slot("c").unwrap().bootstrap_pending);
        // One more attempt that only the floor file remembers.
        log.test_fail_next_manifest_write(injected());
        let mut other = test_slot(1);
        other.name = "d".into();
        assert!(log.create_slot_acked(other.clone(), 1).is_err());
        log.flush_and_sync().unwrap();
        drop(log);

        // Only the segments and the floor survive.
        std::fs::remove_file(dir.join(MANIFEST_CURRENT_FILE)).unwrap();
        let log = CdcLog::open(dir.clone(), CdcConfig::default()).unwrap();
        assert!(log.list_slots().is_empty());
        log.resolve_history(1, 0).unwrap();
        log.note_recording_armed_at(1).unwrap();
        assert_eq!(log.create_slot_acked(other, 1).unwrap().generation, 5);
        assert!(matches!(
            log.check_slot(&third),
            Err(Error::CdcStaleGeneration(_))
        ));
        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
    }

    #[test]
    fn an_exhausted_generation_counter_refuses_new_slots_and_keeps_existing_ones() {
        let dir = a4_log_dir("generation_exhausted");
        let log = CdcLog::open(dir.clone(), CdcConfig::default()).unwrap();
        log.lock_inner().manifest.next_generation = u64::MAX - 1;
        let last = log.create_slot_acked(test_slot(0), 0).unwrap();
        assert_eq!(last.generation, u64::MAX - 1);
        let mut extra = test_slot(0);
        extra.name = "extra".into();
        let refuse = |log: &CdcLog| {
            assert!(matches!(
                log.create_slot_acked(extra.clone(), 0),
                Err(Error::CdcInvalidSubscription(_))
            ));
            assert_eq!(log.list_slots(), std::slice::from_ref(&last));
        };
        refuse(&log);
        drop(log);
        let log = CdcLog::open(dir.clone(), CdcConfig::default()).unwrap();
        refuse(&log);
        log.check_slot(&last).unwrap();
        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
    }

    /// The floor backs up the manifest's allocator. Damage to the backup alone must not take the
    /// database offline, but damage to both leaves no proof that a generation is unused.
    #[test]
    fn a_corrupt_generation_floor_is_fatal_only_without_a_verified_manifest() {
        let dir = a4_log_dir("generation_floor");
        let log = CdcLog::open(dir.clone(), CdcConfig::default()).unwrap();
        log.create_slot_acked(test_slot(0), 0).unwrap();
        log.append_committed(1, TxnId(1), &[1u8; 16]).unwrap();
        drop(log);
        let floor = dir.join("generation.floor");
        std::fs::write(&floor, [7u8; 12]).unwrap();
        let log = CdcLog::open(dir.clone(), CdcConfig::default()).unwrap();
        assert_eq!(crate::cdc::manifest::generation_floor(&dir).unwrap(), 2);
        let mut next = test_slot(1);
        next.name = "d".into();
        assert_eq!(log.create_slot_acked(next, 1).unwrap().generation, 2);
        drop(log);
        std::fs::write(&floor, [7u8; 12]).unwrap();
        std::fs::remove_file(dir.join(MANIFEST_CURRENT_FILE)).unwrap();
        assert!(matches!(
            CdcLog::open(dir.clone(), CdcConfig::default()),
            Err(Error::CdcCorrupt { .. })
        ));
        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
    }

    /// `discard_after` must finish after a crash between any two of its steps.
    #[test]
    fn discarding_frames_ahead_of_the_wal_resumes_after_an_interruption() {
        let timestamps = |dir: &std::path::Path, log: CdcLog| {
            let mut raw = Vec::new();
            for seg in log.lock_inner().manifest.segments.clone() {
                let path = dir.join(segment_filename(seg.seg_id));
                let mut r = crate::cdc::segment::SegmentReader::open(
                    path,
                    seg.seg_id,
                    seg.sealed,
                    seg.data_end_offset,
                )
                .unwrap();
                while let Some(frame) = r.next_frame().unwrap() {
                    raw.push(frame.commit_ts);
                }
            }
            raw
        };
        for interruption in ["none", "before manifest", "before truncation"] {
            let dir = std::env::temp_dir()
                .join(format!("fdb_cdc_discard_{}", std::process::id()))
                .join("cdc");
            let log = open_log_with_one_sealed_segment(&dir);
            log.create_slot_acked(test_slot(0), 0).unwrap();
            let first = dir.join(segment_filename(1));
            let sealed = std::fs::read(&first).unwrap();
            let log = match interruption {
                "before manifest" => {
                    log.test_fail_next_manifest_write(injected());
                    assert!(log.discard_after(3).is_err());
                    drop(log);
                    CdcLog::open(dir.clone(), CdcConfig::default()).unwrap()
                }
                "before truncation" => {
                    log.discard_after(3).unwrap();
                    drop(log);
                    std::fs::write(&first, &sealed).unwrap();
                    CdcLog::open(dir.clone(), CdcConfig::default()).unwrap()
                }
                _ => log,
            };
            log.discard_after(3).unwrap();
            assert_eq!(log.last_commit_ts(), 3, "{interruption}");
            assert!(!dir.join(segment_filename(2)).exists());
            log.append_committed(4, TxnId(40), &[9u8; 16]).unwrap();
            assert_eq!(log.list_slots().len(), 1);
            log.flush_and_sync().unwrap();
            drop(log);
            let log = CdcLog::open(dir.clone(), CdcConfig::default()).unwrap();
            assert_eq!(timestamps(&dir, log), [1, 2, 3, 4], "{interruption}");
            let _ = std::fs::remove_dir_all(dir.parent().unwrap());
        }
    }

    /// Bounds that describe discarded commits must not outlive them, or the replacements would
    /// be reported as evicted.
    #[test]
    fn discarding_frames_lowers_every_bound_past_the_recovered_head() {
        let dir = a4_log_dir("discard_bounds");
        let config = CdcConfig {
            enabled: true,
            ..CdcConfig::default()
        };
        let log = CdcLog::open(dir.clone(), config).unwrap();
        {
            let mut guard = log.lock_inner();
            guard.manifest.recording_complete_from = 9;
            guard.manifest.min_available_commit_ts = 9;
            guard.manifest.reseed_through = 8;
            guard.manifest.flushed_commit_ts = 8;
            guard.last_commit_ts = 8;
        }
        log.discard_after(3).unwrap();
        assert_eq!(log.history_available_from(3), 4);
        log.create_slot_acked(test_slot(3), 3).unwrap();
        log.append_committed(4, TxnId(4), &[1u8; 16]).unwrap();
        let _ = std::fs::remove_dir_all(dir.parent().unwrap());
    }
}
