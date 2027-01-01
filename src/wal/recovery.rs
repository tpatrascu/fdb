//! ARIES-inspired Crash Recovery (Analysis -> Redo -> Undo) and Checkpointing.

use std::collections::{HashMap, HashSet, hash_map::Entry};

use crate::error::{Error, Result};
use crate::page::index_page::{IndexLeafMut, index_page_owner, validate_tree_page};
use crate::page::meta::{CatalogData, MetaPageData};
use crate::page::pax_leaf::{NoOverflowWriter, PaxLeafMut};
use crate::page::{
    PageBuf, PageHeader, PageType, init_free_page, read_free_page_next, stamp_page_checksum,
    validate_page_size,
};
use crate::storage::disk::DiskManager;
use crate::types::{IndexId, Lsn, PageId, TableId, TableSchema, TxnId, Value};
use crate::wal::manager::WalManager;
use crate::wal::old_bytes::DamagedLeaf;
use crate::wal::record::{WalFrame, WalRecord};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveredTxnStatus {
    Committed(u64),
    Aborted,
}

#[derive(Debug, Clone)]
pub enum RecoveredCdcFrame {
    Txn {
        commit_ts: u64,
        txn_id: TxnId,
        /// Ordered encoded `CdcEntry::ZSetDelta` payloads from `LogicalDeltaChunk`s.
        chunks: Vec<Vec<u8>>,
    },
    Ddl {
        commit_ts: u64,
        /// Encoded `CdcEntry::Ddl` payload from `LogicalDdl`.
        payload: Vec<u8>,
    },
}

impl RecoveredCdcFrame {
    pub fn commit_ts(&self) -> u64 {
        match self {
            RecoveredCdcFrame::Txn { commit_ts, .. } | RecoveredCdcFrame::Ddl { commit_ts, .. } => {
                *commit_ts
            }
        }
    }
}

/// No LSN, transaction, timestamp or row is ever counted this far. A larger one in a file is damage,
/// and going on from there would overflow.
pub(crate) const MAX_COUNTER: u64 = u64::MAX / 2;

#[derive(Debug)]
pub struct RecoveryResult {
    pub next_lsn: Lsn,
    pub next_txn_id: TxnId,
    pub next_commit_ts: u64,
    pub committed_head: u64,
    pub next_table_id: u32,
    pub next_index_id: u32,
    pub next_view_id: u32,
    /// Highest `commit_ts` that a `Checkpoint` record or the meta page *claims* was flushed to
    /// `<db_dir>/cdc/`. **Diagnostic only — never a projection or buffering predicate.**
    /// `CdcLog::open` reconciles a truncated segment tail downwards and deliberately ignores the
    /// persisted `flushed_commit_ts`, so this value can overstate what the CDC log actually
    /// holds; filtering on it would discard the only surviving copy of those frames. The
    /// authority is `CdcLog::last_commit_ts()`, which `Database::open` passes to
    /// [`recover`] as `cdc_projected_through` and reuses for the projection loop itself.
    pub cdc_flushed_commit_ts: u64,
    /// Transactions before this one have committed if they are not in `txn_statuses`.
    pub settled_before: TxnId,
    pub txn_statuses: HashMap<TxnId, RecoveredTxnStatus>,
    /// Committed logical CDC frames above `cdc_projected_through`, in strict `commit_ts` order —
    /// i.e. exactly the frames `Database::open` must project into `CdcLog`. Frames at or below
    /// that floor are validated but never materialised (R44).
    pub recovered_cdc_frames: Vec<RecoveredCdcFrame>,
    pub replayed_records: usize,
    pub undone_txns: usize,
    pub truncated_corrupt_tail: bool,
}

/// Run crash recovery over `data.pax` + `wal.log` before bringing the buffer pool online.
///
/// `cdc_projected_through` is the highest `commit_ts` already durably present in the reopened
/// [`crate::cdc::CdcLog`] (`CdcLog::last_commit_ts()`), and is the floor for materialising the
/// logical CDC tail (R44): a `LogicalDeltaChunk` payload is moved out of the WAL frame exactly
/// when its transaction's `commit_ts` exceeds it, which is exactly when `Database::open`'s
/// projection loop would act on the frame. Without the floor every logical chunk in the whole
/// log was cloned into memory and then discarded at projection time, making recovery memory
/// proportional to the total WAL size rather than to the unprojected tail — and `checkpoint()`
/// only truncates `wal.log` when no transaction is active, so chunks accumulate across
/// checkpoints.
///
/// Nothing that was only read counts as saved. After a failed sync, the page cache may have contents
/// that are not on disk, and another sync does not write them (see
/// [`Syncs`](crate::storage::syncs::Syncs)). It may have failed just before the crash. So this writes
/// the log anew, then every page that a record names, even if it already has the change.
///
/// Pass the *live* CDC watermark, never `MetaPageData::cdc_flushed_commit_ts`: that persisted
/// value can overstate what the CDC log actually holds (`CdcLog::open` reconciles a truncated
/// segment tail *downwards* and deliberately ignores the persisted `flushed_commit_ts` so this
/// projection refills the hole). Filtering on it would silently drop the only surviving copy of
/// those frames.
pub fn recover(
    disk: &DiskManager,
    wal: &WalManager,
    cdc_projected_through: u64,
) -> Result<RecoveryResult> {
    // Decide file identity BEFORE touching `wal.log`: reading the WAL truncates a corrupt tail,
    // which would irreversibly damage a legacy or foreign log during an open that must fail.
    let disk_meta = disk
        .read_page(PageId::META)
        .and_then(|buf| MetaPageData::read_from(&buf));
    if matches!(
        &disk_meta,
        Err(Error::UnsupportedFileFormat { .. }) | Err(Error::UnsupportedFormatVersion { .. })
    ) {
        // `Error` is not `Clone`, so surface the original after the borrow ends.
        return Err(disk_meta.unwrap_err());
    }

    // Any other failure (torn page, checksum mismatch, missing page) stays recoverable: a
    // checkpointed WAL may still carry a usable page-0 image.
    //
    // Recovery streams `wal.log` in passes instead of loading it (`e82b170/F-043`). This first
    // pass keeps only per-frame metadata, the newest checkpoint meta image and the outcome
    // maxima; payloads needed later are re-read by offset or by the redo passes.
    let mut frames = wal.frame_iter()?;
    // Newest `PageImage(META)`: `(lsn, image)`. Validated after the pass, as before.
    let mut last_meta_image: Option<(Lsn, Vec<u8>)> = None;
    let mut log_start = None;
    let mut max_lsn = 0u64;
    let mut next_txn_id = 0u64;
    let mut next_commit_ts = 0u64;
    let mut committed_head = 0u64;
    let mut cdc_flushed_commit_ts = 0u64;

    // --- Phase 1: Analysis ---
    // Locate the latest Checkpoint record (if any) and reconstruct transaction outcomes.
    let mut txn_statuses: HashMap<TxnId, RecoveredTxnStatus> = HashMap::new();
    let mut settled_before = TxnId(1);
    let mut seen_txns: HashSet<TxnId> = HashSet::new();
    // Where each committed transaction's logical chunks live, *not* their payloads: the owning
    // `commit_ts` is only known once this scan reaches the `TxnCommit` record, and
    // `cdc_projected_through` cannot be applied before then. Recording `(seq, is_last, offset)`
    // keeps the analysis pass allocation-free in payload bytes while still letting the assembly
    // pass below validate every committed transaction's chunk sequence.
    let mut chunk_frames: HashMap<TxnId, Vec<(u32, bool, u64)>> = HashMap::new();
    let mut recovered_ddls: Vec<(u64, u64)> = Vec::new();
    // A `LogicalDdl` counts only if the very next frame is its committing catalog record.
    let mut pending_ddl: Option<(u64, u64)> = None;

    while let Some(frame) = frames.next_frame()? {
        if let Some((commit_ts, offset)) = pending_ddl.take() {
            // `LogicalDdl` is always appended atomically immediately BEFORE its committing
            // `PageImage(CATALOG)` or `DropTable` frame in `append_batch`. If that committing
            // frame was torn/missing, discard this `LogicalDdl`.
            if matches!(
                &frame.record,
                WalRecord::PageImage {
                    page_id: PageId::CATALOG,
                    ..
                } | WalRecord::DropTable { .. }
            ) {
                next_commit_ts = next_commit_ts.max(commit_ts.saturating_add(1));
                recovered_ddls.push((commit_ts, offset));
            }
        }
        log_start.get_or_insert(frame.lsn);
        if frame.lsn.0 > max_lsn {
            max_lsn = frame.lsn.0;
        }
        if !frame.txn_id.is_none() {
            seen_txns.insert(frame.txn_id);
            if frame.txn_id.0 >= next_txn_id {
                next_txn_id = frame.txn_id.0.saturating_add(1);
            }
        }
        match frame.record {
            WalRecord::PageImage {
                page_id: PageId::META,
                image,
            } => {
                last_meta_image = Some((frame.lsn, image));
            }
            WalRecord::Checkpoint {
                checkpoint_lsn,
                next_txn_id: ck_txn,
                next_commit_ts: ck_ts,
                committed_head: ck_head,
                cdc_flushed_commit_ts: ck_cdc_ts,
                settled_before: ck_settled,
                committed_txns,
                aborted_txns,
            } => {
                if checkpoint_lsn.0 > max_lsn {
                    max_lsn = checkpoint_lsn.0;
                }
                if ck_settled > ck_txn {
                    return Err(Error::CorruptWal {
                        offset: frame.byte_offset,
                        reason: "the checkpoint calls transactions committed that had not begun"
                            .into(),
                    });
                }
                settled_before = settled_before.max(ck_settled);
                next_txn_id = next_txn_id.max(ck_txn.0);
                next_commit_ts = next_commit_ts.max(ck_ts);
                committed_head = committed_head.max(ck_head);
                cdc_flushed_commit_ts = cdc_flushed_commit_ts.max(ck_cdc_ts);
                for (tid, ts) in committed_txns {
                    txn_statuses.insert(tid, RecoveredTxnStatus::Committed(ts));
                }
                for tid in aborted_txns {
                    txn_statuses.insert(tid, RecoveredTxnStatus::Aborted);
                }
            }
            WalRecord::LogicalDeltaChunk { seq, is_last, .. } => {
                chunk_frames.entry(frame.txn_id).or_default().push((
                    seq,
                    is_last,
                    frame.byte_offset,
                ));
            }
            WalRecord::LogicalDdl { commit_ts, .. } => {
                pending_ddl = Some((commit_ts, frame.byte_offset));
            }
            WalRecord::TxnCommit { txn_id, commit_ts } => {
                txn_statuses.insert(txn_id, RecoveredTxnStatus::Committed(commit_ts));
                next_txn_id = next_txn_id.max(txn_id.0.saturating_add(1));
                next_commit_ts = next_commit_ts.max(commit_ts.saturating_add(1));
            }
            WalRecord::TxnAbort { txn_id } => {
                txn_statuses.insert(txn_id, RecoveredTxnStatus::Aborted);
                next_txn_id = next_txn_id.max(txn_id.0.saturating_add(1));
            }
            _ => {}
        }
    }
    let valid_len = frames.valid_len();
    let had_corrupt_tail = frames.had_corrupt_tail();

    let checkpoint = match &last_meta_image {
        Some((lsn, image)) => Some((image.as_slice(), validate_checkpoint_meta(image, *lsn)?)),
        None => None,
    };
    let (meta, restore_meta) = match checkpoint {
        Some((image, backup))
            if disk_meta
                .as_ref()
                .map_or(true, |meta| meta.lsn < backup.lsn) =>
        {
            if image.len() != disk.page_size() {
                return Err(Error::CorruptPage {
                    page_id: PageId::META,
                    reason: "checkpoint page size differs from the database".into(),
                });
            }
            (backup, Some(image.to_vec()))
        }
        _ => (disk_meta?, None),
    };
    let has_checkpoint = last_meta_image.is_some();
    drop(last_meta_image);
    let next_txn_id = next_txn_id.max(meta.next_txn_id.0);
    let next_commit_ts = next_commit_ts.max(meta.next_commit_ts);
    let mut next_table_id = meta.next_table_id;
    let mut next_index_id = meta.next_index_id;
    let mut next_view_id = meta.next_view_id;
    let cdc_flushed_commit_ts = cdc_flushed_commit_ts.max(meta.cdc_flushed_commit_ts);
    let max_lsn = max_lsn.max(meta.lsn.0.max(meta.checkpoint_lsn.0));
    committed_head = committed_head.max(meta.committed_head);
    for status in txn_statuses.values() {
        if let RecoveredTxnStatus::Committed(ts) = status {
            committed_head = committed_head.max(*ts);
        }
    }
    // A snapshot of such a head would see the commits that come after it.
    if committed_head != 0 && committed_head >= next_commit_ts {
        return Err(Error::CorruptPage {
            page_id: PageId::META,
            reason: format!(
                "this page or the log has commit timestamp {committed_head}, but the next one is {next_commit_ts}"
            ),
        });
    }
    for (name, number) in [
        ("LSN", max_lsn),
        ("transaction", next_txn_id),
        (
            "commit timestamp",
            next_commit_ts.max(cdc_flushed_commit_ts),
        ),
    ] {
        if number > MAX_COUNTER {
            return Err(Error::CorruptPage {
                page_id: PageId::META,
                reason: format!("this page or the log has {name} {number}, which nothing reaches"),
            });
        }
    }
    // Before any page that has a change of these records, and without a damaged tail.
    wal.renew(valid_len)?;

    // Any transaction that wrote WAL records without a Commit/Abort record crashed in-flight.
    let mut uncommitted_txns: HashSet<TxnId> = HashSet::new();
    for &tid in &seen_txns {
        if let std::collections::hash_map::Entry::Vacant(slot) = txn_statuses.entry(tid) {
            uncommitted_txns.insert(tid);
            slot.insert(RecoveredTxnStatus::Aborted);
        }
    }

    // Assemble committed logical CDC frames in strict `commit_ts` order (uncommitted/aborted
    // transactions' `LogicalDeltaChunk`s are discarded automatically, so a never-committed
    // transaction's chunks — however many — are never materialised at all).
    //
    // Only the unprojected tail is materialised: a payload is moved out of its WAL frame exactly
    // when `commit_ts > cdc_projected_through`, which is exactly when `Database::open`'s
    // projection loop would act on it. Chunk sequence validity is still checked for *every*
    // committed transaction, including already-projected ones, so this bounds memory without
    // narrowing corruption detection. Moving rather than cloning is sound because no later
    // recovery pass reads `LogicalDeltaChunk` or `LogicalDdl` records — redo matches neither.
    let mut recovered_cdc_frames: Vec<RecoveredCdcFrame> = Vec::new();
    for (txn_id, chunks) in chunk_frames {
        let Some(&RecoveredTxnStatus::Committed(commit_ts)) = txn_statuses.get(&txn_id) else {
            continue;
        };
        let project = commit_ts > cdc_projected_through;
        let mut payloads = Vec::with_capacity(if project { chunks.len() } else { 0 });
        let mut saw_last = false;
        // Byte offset of the most recently inspected chunk frame, so a sequencing error names a
        // real position in `wal.log` rather than the placeholder `offset: 0` (F-033).
        // `chunk_frames` entries are only ever created by pushing, so `chunks` is never empty
        // and this is always overwritten before either error below can fire.
        let mut chunk_offset = 0u64;
        for (expected_seq, (seq, is_last, offset)) in chunks.into_iter().enumerate() {
            chunk_offset = offset;
            if seq != expected_seq as u32 || saw_last {
                return Err(Error::CorruptWal {
                    offset: chunk_offset,
                    reason: format!(
                        "non-contiguous LogicalDeltaChunk sequence for committed txn {}: \
                         the frame at this offset carries seq {seq} (is_last={is_last}), \
                         expected seq {expected_seq}{}",
                        txn_id.0,
                        if saw_last {
                            " after an is_last chunk"
                        } else {
                            ""
                        }
                    ),
                });
            }
            saw_last = is_last;
            if project {
                let WalRecord::LogicalDeltaChunk { payload, .. } = frames.frame_at(offset)?.record
                else {
                    return Err(Error::CorruptWal {
                        offset,
                        reason: "LogicalDeltaChunk frame changed between recovery passes".into(),
                    });
                };
                payloads.push(payload);
            }
        }
        if !saw_last {
            return Err(Error::CorruptWal {
                offset: chunk_offset,
                reason: format!(
                    "committed txn {} is missing final LogicalDeltaChunk; its last chunk \
                     frame starts at this offset",
                    txn_id.0
                ),
            });
        }
        if project {
            recovered_cdc_frames.push(RecoveredCdcFrame::Txn {
                commit_ts,
                txn_id,
                chunks: payloads,
            });
        }
    }
    // Resolve cancellations before considering TxnCommit. Allocation can end
    // above publication, and a paired DDL can be newer than every user commit.
    for (commit_ts, offset) in recovered_ddls {
        committed_head = committed_head.max(commit_ts);
        if commit_ts <= cdc_projected_through {
            continue;
        }
        let WalRecord::LogicalDdl { payload, .. } = frames.frame_at(offset)?.record else {
            return Err(Error::CorruptWal {
                offset,
                reason: "LogicalDdl frame changed between recovery passes".into(),
            });
        };
        recovered_cdc_frames.push(RecoveredCdcFrame::Ddl { commit_ts, payload });
    }
    drop(frames);
    recovered_cdc_frames.sort_unstable_by_key(RecoveredCdcFrame::commit_ts);

    let mut page_cache = HashMap::new();
    let mut dirty_pages = HashSet::new();
    let mut max_page_id_seen = meta.next_page_id;
    let mut root_changes = HashMap::new();
    // Root changes are keyed by the full owner, and only installed on a catalog entry whose
    // page image agrees: a split record belonging to an earlier incarnation of an index must
    // never redirect a later catalog object (see `IndexBuildBegin`).
    let mut index_root_changes = HashMap::<(TableId, IndexId), (PageId, Lsn)>::new();
    let mut dropped_tables = HashMap::<TableId, Lsn>::new();
    let mut truncated_tables = HashMap::<TableId, Lsn>::new();
    let mut dropped_indexes = HashMap::<IndexId, Lsn>::new();
    let mut retired_pages = HashMap::<PageId, (TableId, Lsn)>::new();
    // Every index identity this log mentions, with the pages attributed to it. Builds that
    // never reached the durable catalog are reclaimed once the final catalog is known.
    let mut index_builds = HashMap::<IndexId, IndexBuildTrace>::new();
    let mut replayed = 0usize;

    // A later full image includes all earlier changes to its page. Install images first
    // so slot records only replay against the page layout that originally received them.
    //
    // Partly written leaves are repaired in this pass too, see `crate::wal::old_bytes`.
    let mut damaged = HashMap::<PageId, DamagedLeaf>::new();
    let mut frames = wal.frame_iter()?;
    while let Some(frame) = frames.next_frame()? {
        if frame.byte_offset >= valid_len {
            break;
        }
        let frame = &frame;
        let images: &[(_, _)] = match &frame.record {
            WalRecord::InsertSlot { page_id, old, .. }
            | WalRecord::UpdateColumns { page_id, old, .. }
            | WalRecord::MarkDeleted { page_id, old, .. }
            | WalRecord::IndexInsert { page_id, old, .. }
            | WalRecord::IndexInsertMany { page_id, old, .. }
            | WalRecord::IndexDelete { page_id, old, .. } => {
                if let Entry::Vacant(entry) = damaged.entry(*page_id) {
                    // Whether anything needs the leaf is only known at the end. So this is no error
                    // yet.
                    if load_page(disk, &mut page_cache, *page_id).is_ok() {
                        continue;
                    }
                    let Ok(page) = disk.read_page_raw(*page_id) else {
                        continue;
                    };
                    entry.insert(DamagedLeaf::new(page));
                }
                let leaf = damaged.get_mut(page_id).expect("it was added above");
                leaf.put_back(old).map_err(|err| Error::CorruptWal {
                    offset: frame.byte_offset,
                    reason: err.to_string(),
                })?;
                continue;
            }
            WalRecord::PageImage {
                page_id: PageId::META,
                ..
            } => continue,
            WalRecord::PageImage { page_id, image } => {
                if apply_page_image(
                    disk,
                    &mut page_cache,
                    &mut dirty_pages,
                    *page_id,
                    image,
                    frame.lsn,
                )? {
                    replayed += 1;
                }
                // A `PageImage` carries no index id, but the image identifies its own owner.
                // Attributing it keeps each traced page's LSN at the *latest* write to that
                // page: a build's root image and its compaction images are logged after the
                // records that name the index, and `recover_free_list` refuses to retire a
                // page whose on-disk LSN is newer than its attribution.
                if let Some((table_id, index_id)) = index_page_owner(image) {
                    index_builds
                        .entry(index_id)
                        .or_insert_with(|| IndexBuildTrace::new(table_id))
                        .touch(*page_id, frame.lsn);
                }
                max_page_id_seen = max_page_id_seen.max(page_id.0.saturating_add(1));
                continue;
            }
            WalRecord::LeafCompaction {
                table_id,
                page_id,
                image,
                retired_overflow,
            } => {
                if apply_page_image(
                    disk,
                    &mut page_cache,
                    &mut dirty_pages,
                    *page_id,
                    image,
                    frame.lsn,
                )? {
                    replayed += 1;
                }
                max_page_id_seen = max_page_id_seen.max(page_id.0.saturating_add(1));
                // The record carries the pages the image stops referencing, so redo and
                // reclamation can never disagree: pages the eager in-memory free already
                // retired are recognized by their free-page header, and the rest are returned
                // to the free list here instead of being stranded.
                if frame.lsn > meta.lsn {
                    for &ovf in retired_overflow {
                        retired_pages.insert(ovf, (*table_id, frame.lsn));
                        max_page_id_seen = max_page_id_seen.max(ovf.0.saturating_add(1));
                    }
                }
                continue;
            }
            WalRecord::DropTable {
                table_id,
                pages,
                catalog_image,
            } => {
                let after_drop = CatalogData::read_from(catalog_image)?;
                if after_drop
                    .tables
                    .iter()
                    .any(|entry| entry.schema.table_id == *table_id)
                    || after_drop
                        .indexes
                        .iter()
                        .any(|entry| entry.def.table_id == *table_id)
                    || dropped_tables.insert(*table_id, frame.lsn).is_some()
                {
                    return Err(Error::CorruptPage {
                        page_id: PageId::CATALOG,
                        reason: "invalid dropped table in WAL".into(),
                    });
                }
                if !table_id.is_system() {
                    next_table_id = next_table_id.max(table_id.0.saturating_add(1));
                }
                if apply_page_image(
                    disk,
                    &mut page_cache,
                    &mut dirty_pages,
                    PageId::CATALOG,
                    catalog_image,
                    frame.lsn,
                )? {
                    replayed += 1;
                }
                if frame.lsn > meta.lsn {
                    for &page_id in pages {
                        retired_pages.insert(page_id, (*table_id, frame.lsn));
                        max_page_id_seen = max_page_id_seen.max(page_id.0.saturating_add(1));
                    }
                }
                continue;
            }
            WalRecord::TruncateTable {
                table_id,
                pages,
                catalog_image,
            } => {
                let after_trunc = CatalogData::read_from(catalog_image)?;
                if !after_trunc
                    .tables
                    .iter()
                    .any(|entry| entry.schema.table_id == *table_id)
                {
                    return Err(Error::CorruptPage {
                        page_id: PageId::CATALOG,
                        reason: "truncated table missing from catalog image in WAL".into(),
                    });
                }
                if !table_id.is_system() {
                    next_table_id = next_table_id.max(table_id.0.saturating_add(1));
                }
                truncated_tables.insert(*table_id, frame.lsn);
                root_changes.remove(table_id);
                index_root_changes.retain(|&(tid, _), _| tid != *table_id);
                if apply_page_image(
                    disk,
                    &mut page_cache,
                    &mut dirty_pages,
                    PageId::CATALOG,
                    catalog_image,
                    frame.lsn,
                )? {
                    replayed += 1;
                }
                if frame.lsn > meta.lsn {
                    for &page_id in pages {
                        retired_pages.insert(page_id, (*table_id, frame.lsn));
                        max_page_id_seen = max_page_id_seen.max(page_id.0.saturating_add(1));
                    }
                }
                continue;
            }
            WalRecord::DropIndex {
                table_id,
                index_id,
                pages,
                catalog_image,
            } => {
                let after_drop = CatalogData::read_from(catalog_image)?;
                if after_drop
                    .indexes
                    .iter()
                    .any(|entry| entry.def.index_id == *index_id)
                    || dropped_indexes.insert(*index_id, frame.lsn).is_some()
                {
                    return Err(Error::CorruptPage {
                        page_id: PageId::CATALOG,
                        reason: "invalid dropped index in WAL".into(),
                    });
                }
                next_index_id = next_index_id.max(index_id.0.saturating_add(1));
                if apply_page_image(
                    disk,
                    &mut page_cache,
                    &mut dirty_pages,
                    PageId::CATALOG,
                    catalog_image,
                    frame.lsn,
                )? {
                    replayed += 1;
                }
                if frame.lsn > meta.lsn {
                    for &page_id in pages {
                        retired_pages.insert(page_id, (*table_id, frame.lsn));
                        max_page_id_seen = max_page_id_seen.max(page_id.0.saturating_add(1));
                    }
                }
                continue;
            }
            WalRecord::TreeSplit {
                table_id,
                new_root,
                pages,
            } => {
                if !new_root.is_none() {
                    if !pages.iter().any(|(id, _)| id == new_root) {
                        return Err(Error::CorruptPage {
                            page_id: *new_root,
                            reason: "split is missing its new root image".into(),
                        });
                    }
                    root_changes.insert(*table_id, (*new_root, frame.lsn));
                }
                pages
            }
            WalRecord::TreeUnlink {
                table_id,
                pages,
                retired,
            } => {
                if frame.lsn > meta.lsn {
                    for &page_id in retired {
                        retired_pages.insert(page_id, (*table_id, frame.lsn));
                        max_page_id_seen = max_page_id_seen.max(page_id.0.saturating_add(1));
                    }
                }
                pages
            }
            WalRecord::FreePages { table_id, pages } => {
                // The record directly in front of a checkpoint belongs to it.
                let is_first = frame.lsn.0 + 1 == meta.checkpoint_lsn.0;
                if frame.lsn > meta.lsn || (is_first && *table_id == TableId(0)) {
                    for &page_id in pages {
                        retired_pages.insert(page_id, (*table_id, frame.lsn));
                        max_page_id_seen = max_page_id_seen.max(page_id.0.saturating_add(1));
                    }
                }
                continue;
            }
            WalRecord::IndexBuildBegin {
                table_id,
                index_id,
                root_page_id,
            } => {
                // A reserved identity is never reusable, even if this build fails.
                next_index_id = next_index_id.max(index_id.0.saturating_add(1));
                index_builds
                    .entry(*index_id)
                    .or_insert_with(|| IndexBuildTrace::new(*table_id))
                    .reserve(*root_page_id, frame.lsn);
                // The build allocated this page even if its image never reached the log, and
                // the allocator drops a free-list head at or above `next_page_id`, so the
                // high-water mark has to cover every page a reclaimed build can contribute.
                max_page_id_seen = max_page_id_seen.max(root_page_id.0.saturating_add(1));
                continue;
            }
            WalRecord::IndexTreeSplit {
                table_id,
                index_id,
                new_root,
                pages,
            } => {
                next_index_id = next_index_id.max(index_id.0.saturating_add(1));
                let trace = index_builds
                    .entry(*index_id)
                    .or_insert_with(|| IndexBuildTrace::new(*table_id));
                for (page_id, _) in pages {
                    trace.touch(*page_id, frame.lsn);
                }
                if !new_root.is_none() {
                    if !pages.iter().any(|(id, _)| id == new_root) {
                        return Err(Error::CorruptPage {
                            page_id: *new_root,
                            reason: "index split is missing its new root image".into(),
                        });
                    }
                    index_root_changes.insert((*table_id, *index_id), (*new_root, frame.lsn));
                }
                pages
            }
            WalRecord::IndexTreeUnlink {
                table_id,
                index_id,
                pages,
                retired,
            } => {
                let trace = index_builds
                    .entry(*index_id)
                    .or_insert_with(|| IndexBuildTrace::new(*table_id));
                for (page_id, _) in pages {
                    trace.touch(*page_id, frame.lsn);
                }
                if frame.lsn > meta.lsn {
                    for &page_id in retired {
                        retired_pages.insert(page_id, (*table_id, frame.lsn));
                        max_page_id_seen = max_page_id_seen.max(page_id.0.saturating_add(1));
                    }
                }
                pages
            }
            _ => continue,
        };
        for (page_id, image) in images {
            if apply_page_image(
                disk,
                &mut page_cache,
                &mut dirty_pages,
                *page_id,
                image,
                frame.lsn,
            )? {
                replayed += 1;
            }
            max_page_id_seen = max_page_id_seen.max(page_id.0.saturating_add(1));
        }
    }

    for (page_id, leaf) in damaged {
        // An image that came later is as good. If a leaf cannot be repaired, reading it fails.
        if let Entry::Vacant(entry) = page_cache.entry(page_id)
            && let Some(page) = leaf.repaired()
        {
            entry.insert(page);
            dirty_pages.insert(page_id);
        }
    }

    let mut catalog = CatalogData::read_from(load_page(disk, &mut page_cache, PageId::CATALOG)?)?;
    let mut catalog_updated = false;
    if !root_changes.is_empty() {
        for entry in &mut catalog.tables {
            if let Some((root, lsn)) = root_changes.remove(&entry.schema.table_id) {
                entry.root_page_id = root;
                catalog.lsn = catalog.lsn.max(lsn);
                catalog_updated = true;
            }
        }
    }
    if !index_root_changes.is_empty() {
        let live = catalog
            .indexes
            .iter_mut()
            .map(|e| ((e.def.table_id, e.def.index_id), &mut e.root_page_id));
        let pending = catalog
            .pending_drops
            .iter_mut()
            .filter_map(|entry| match entry.kind {
                crate::page::meta::PendingDropKind::Index { table_id, index_id } => {
                    Some(((table_id, index_id), &mut entry.root_page_id))
                }
                _ => None,
            });
        for (owner, root_page_id) in live.chain(pending) {
            let Some((root, lsn)) = index_root_changes.remove(&owner) else {
                continue;
            };
            // Install the recorded root only when the page itself names this index. Together
            // with the never-reused identities this keeps a split record from an earlier
            // incarnation (a failed build, or an index dropped with its table) from
            // redirecting a later catalog object at a freed or repurposed page.
            let page_owner = load_page(disk, &mut page_cache, root)
                .ok()
                .and_then(|buf| index_page_owner(buf));
            if page_owner != Some(owner) {
                continue;
            }
            *root_page_id = root;
            catalog.lsn = catalog.lsn.max(lsn);
            catalog_updated = true;
        }
    }
    let mut surviving_indexes: HashSet<IndexId> = catalog
        .indexes
        .iter()
        .map(|entry| entry.def.index_id)
        .collect();
    let mut pending_drop_tables: HashSet<TableId> = HashSet::new();
    let mut pending_drop_indexes: HashSet<IndexId> = HashSet::new();
    for pending in &catalog.pending_drops {
        match &pending.kind {
            crate::page::meta::PendingDropKind::Index { table_id, index_id } => {
                if !table_id.is_system() {
                    next_table_id = next_table_id.max(table_id.0.saturating_add(1));
                }
                next_index_id = next_index_id.max(index_id.0.saturating_add(1));
                pending_drop_indexes.insert(*index_id);
                // Keep the tree intact through recovery so `Database::open` reclaims every page
                // cleanly via `reclaim_pending_drops`.
                surviving_indexes.insert(*index_id);
            }
            crate::page::meta::PendingDropKind::Table {
                table_id, indexes, ..
            } => {
                if !table_id.is_system() {
                    next_table_id = next_table_id.max(table_id.0.saturating_add(1));
                }
                pending_drop_tables.insert(*table_id);
                for &(index_id, _) in indexes {
                    next_index_id = next_index_id.max(index_id.0.saturating_add(1));
                    pending_drop_indexes.insert(index_id);
                    surviving_indexes.insert(index_id);
                }
            }
        }
    }
    for &index_id in &surviving_indexes {
        next_index_id = next_index_id.max(index_id.0.saturating_add(1));
    }
    next_view_id = next_view_id.max(catalog.next_view_id);
    for view in &catalog.views {
        next_view_id = next_view_id.max(view.view_id.0.saturating_add(1));
    }
    if catalog_updated {
        load_page(disk, &mut page_cache, PageId::CATALOG)?.with_mut(|buf| catalog.write_to(buf))?;
        dirty_pages.insert(PageId::CATALOG);
    }
    let schemas: HashMap<_, _> = catalog
        .tables
        .into_iter()
        .map(|entry| (entry.schema.table_id, entry.schema))
        .collect();
    let is_retired = |page_id, lsn| {
        let retired = retired_pages.get(&page_id);
        retired.is_some_and(|&(_, retired_lsn)| lsn < retired_lsn)
    };

    let mut frames = wal.frame_iter()?;
    while let Some(frame) = frames.next_frame()? {
        if frame.byte_offset >= valid_len {
            break;
        }
        let frame = &frame;
        match &frame.record {
            WalRecord::IndexInsert {
                table_id,
                index_id,
                page_id,
                ..
            }
            | WalRecord::IndexInsertMany {
                table_id,
                index_id,
                page_id,
                ..
            }
            | WalRecord::IndexDelete {
                table_id,
                index_id,
                page_id,
                ..
            } => {
                if dropped_tables
                    .get(table_id)
                    .is_some_and(|drop_lsn| frame.lsn < *drop_lsn)
                    || truncated_tables
                        .get(table_id)
                        .is_some_and(|trunc_lsn| frame.lsn < *trunc_lsn)
                    || dropped_indexes
                        .get(index_id)
                        .is_some_and(|drop_lsn| frame.lsn < *drop_lsn)
                    || pending_drop_tables.contains(table_id)
                    || pending_drop_indexes.contains(index_id)
                {
                    continue;
                }
                next_index_id = next_index_id.max(index_id.0.saturating_add(1));
                index_builds
                    .entry(*index_id)
                    .or_insert_with(|| IndexBuildTrace::new(*table_id))
                    .touch(*page_id, frame.lsn);
                // A crash can tear a leaf that is free by now, see below.
                if is_retired(*page_id, frame.lsn) {
                    continue;
                }
                let buf = load_page(disk, &mut page_cache, *page_id)?;
                dirty_pages.insert(*page_id);
                if PageHeader::read_lsn(buf) >= frame.lsn {
                    continue;
                }
                buf.with_mut(|b| -> Result<()> {
                    let mut leaf = IndexLeafMut::open(b)?;
                    let page = leaf.as_ref();
                    if page.table_id() != *table_id || page.index_id() != *index_id {
                        return Err(Error::CorruptPage {
                            page_id: *page_id,
                            reason: "WAL index record does not match index leaf owner".into(),
                        });
                    }
                    match &frame.record {
                        WalRecord::IndexInsert { key, .. } => {
                            leaf.insert_key(key)?;
                        }
                        // One after the other, so this changes the same bytes as the first time.
                        WalRecord::IndexInsertMany { keys, .. } => {
                            for key in keys {
                                leaf.insert_key(key)?;
                            }
                        }
                        WalRecord::IndexDelete { key, .. } => {
                            leaf.delete_key(key)?;
                        }
                        _ => unreachable!(),
                    }
                    leaf.set_lsn(frame.lsn);
                    stamp_page_checksum(b);
                    Ok(())
                })?;
                replayed += 1;
                continue;
            }
            _ => {}
        }
        let (table_id, page_id, slot) = match &frame.record {
            WalRecord::InsertSlot { values, .. } if values.is_empty() => {
                // Overflow inserts log an empty InsertSlot undo anchor followed by a full
                // PageImage; the anchor alone does not carry row bytes.
                continue;
            }
            WalRecord::InsertSlot {
                table_id,
                page_id,
                slot,
                ..
            }
            | WalRecord::UpdateColumns {
                table_id,
                page_id,
                slot,
                ..
            }
            | WalRecord::MarkDeleted {
                table_id,
                page_id,
                slot,
                ..
            }
            | WalRecord::ClearSlot {
                table_id,
                page_id,
                slot,
            } => (*table_id, *page_id, *slot),
            _ => continue,
        };

        // Atomic drop / truncate records retire the table's old pages, including slot
        // changes that were never written to those data pages. Pending deferred drops will be
        // reclaimed cleanly by `Database::open`.
        if dropped_tables
            .get(&table_id)
            .is_some_and(|drop_lsn| frame.lsn < *drop_lsn)
            || truncated_tables
                .get(&table_id)
                .is_some_and(|trunc_lsn| frame.lsn < *trunc_lsn)
            || pending_drop_tables.contains(&table_id)
        {
            continue;
        }
        // The same holds for the leaves of a collapsed tree and for unlinked ones.
        if is_retired(page_id, frame.lsn) {
            continue;
        }
        let buf = load_page(disk, &mut page_cache, page_id)?;
        dirty_pages.insert(page_id);
        if PageHeader::read_lsn(buf) >= frame.lsn {
            continue;
        }
        let schema = schemas.get(&table_id).ok_or_else(|| Error::CorruptPage {
            page_id,
            reason: "WAL references a missing table".into(),
        })?;
        buf.with_mut(|b| -> Result<()> {
            let mut leaf = PaxLeafMut::open(b)?;
            let page = leaf.as_ref();
            if page.table_id() != table_id
                || usize::from(slot) >= page.slot_capacity()
                || page.num_columns() > schema.columns.len()
            {
                return Err(Error::CorruptPage {
                    page_id,
                    reason: "WAL record does not match the leaf layout".into(),
                });
            }

            // ADD COLUMN is append-only. Replay old records with the prefix stored on the page.
            let page_schema;
            let schema = if page.num_columns() == schema.columns.len() {
                schema
            } else {
                page_schema = TableSchema {
                    columns: schema.columns[..page.num_columns()].to_vec(),
                    version: page.schema_version(),
                    ..schema.clone()
                };
                &page_schema
            };

            match &frame.record {
                WalRecord::InsertSlot { row_id, values, .. } => {
                    schema.validate_row(values)?;
                    leaf.insert_row_at_slot(
                        schema,
                        slot,
                        *row_id,
                        frame.txn_id,
                        TxnId::NONE,
                        values,
                        &mut NoOverflowWriter,
                    )?;
                }
                WalRecord::UpdateColumns { updates, .. } => {
                    let updates = updates
                        .iter()
                        .map(|(col, value)| (usize::from(*col), value.clone()))
                        .collect::<Vec<_>>();
                    replay_columns(&mut leaf, schema, slot, frame.txn_id, &updates)?;
                }
                WalRecord::MarkDeleted { xmax, .. } => leaf.mark_deleted(slot, *xmax),
                WalRecord::ClearSlot { .. } => leaf.clear_slot(schema, slot, &mut Vec::new())?,
                _ => unreachable!(),
            }
            leaf.set_lsn(frame.lsn);
            stamp_page_checksum(b);
            Ok(())
        })?;
        replayed += 1;
    }

    // An index build that never reached the durable catalog owns a complete tree that no
    // catalog object can vacuum or drop, so redo would otherwise leave it allocated forever
    // (one tree per interrupted CREATE INDEX). Retire its pages through the same free-list
    // reconstruction that drop records use; per-page attribution carries the last LSN that
    // wrote the page, so a page a later owner rewrote is skipped there.
    //
    // That attribution has to be *complete*, or `recover_free_list` skips a page the build
    // really does own and strands it permanently. It is complete because an index page is only
    // ever written by the following record types, and all of them are attributed above:
    // `IndexTreeSplit`, `IndexTreeUnlink`, `IndexInsert`, `IndexInsertMany` and `IndexDelete` name
    // their index, and a bare `PageImage` (a build root or a leaf compaction) is attributed from the
    // owner stored in the image itself.
    for (index_id, trace) in index_builds {
        // A live index owns its pages; nothing else may retire them. A *dropped* index is not
        // skipped: its drop record retires only the pages the catalog knew about, so a build
        // that was abandoned before publication and whose table or index was later dropped
        // still needs its own pages accounted for. If a page was also retired by a record, the
        // later of the two counts: a build may have taken a page that was freed before it.
        if surviving_indexes.contains(&index_id) {
            continue;
        }
        for (page_id, last) in trace.pages {
            let retired = retired_pages.entry(page_id).or_insert(last);
            if retired.1 < last.1 {
                *retired = last;
            }
        }
    }

    // Undo is logical: versions created by aborted transactions are invisible, and
    // their deletes are ignored. Vacuum reclaims their storage by transaction ID.
    // Replaying old slot addresses backwards could overwrite a later row version.

    if !has_checkpoint {
        // Nothing else has these pages if the sync failed that should have created the database.
        load_page(disk, &mut page_cache, PageId::META)?;
        dirty_pages.extend([PageId::META, PageId::CATALOG]);
    }

    // Flush all dirty recovered pages to disk.
    for pid in dirty_pages {
        if let Some(buf) = page_cache.get_mut(&pid) {
            disk.write_page(pid, buf)?;
        }
    }

    // Ensure disk allocator knows about all recovered page IDs.
    let disk_pages = disk.num_pages_on_disk()?;
    let final_next_page_id = max_page_id_seen.max(disk_pages).max(2);
    if let Some(image) = &restore_meta {
        disk.write_page_prechecksummed(PageId::META, image)?;
    }
    wal.set_next_lsn(Lsn(max_lsn + 1));
    wal.set_log_start(log_start.unwrap_or(Lsn(max_lsn + 1)));
    let is_known = |page_id| page_cache.contains_key(&page_id);
    let new_free = disk.find_new_free_pages(meta.next_page_id, is_known)?;
    if !retired_pages.is_empty()
        || !new_free.is_empty()
        || (!meta.free_list_head.is_none() && max_lsn > meta.lsn.0)
    {
        recover_free_list(
            disk,
            wal,
            final_next_page_id,
            &meta,
            retired_pages,
            &new_free,
        )?;
    } else {
        disk.set_alloc_state(final_next_page_id, meta.free_list_head, meta.free_pages);
    }
    disk.sync()?;

    let next_lsn = Lsn(wal.current_lsn().0 + 1);

    Ok(RecoveryResult {
        next_lsn,
        next_txn_id: TxnId(next_txn_id),
        next_commit_ts,
        committed_head,
        next_table_id,
        next_index_id,
        next_view_id,
        cdc_flushed_commit_ts,
        settled_before,
        txn_statuses,
        recovered_cdc_frames,
        replayed_records: replayed,
        undone_txns: uncommitted_txns.len(),
        truncated_corrupt_tail: had_corrupt_tail,
    })
}

/// Pages attributed to one secondary index identity by the records in this log, with the last
/// LSN that names each page, and the table in its header if that record wrote it. Built for every
/// index the log mentions so that recovery can both keep `next_index_id` past identities whose
/// catalog entry is gone and reclaim the pages of a build that never became durable.
struct IndexBuildTrace {
    table_id: TableId,
    pages: HashMap<PageId, (TableId, Lsn)>,
}

impl IndexBuildTrace {
    fn new(table_id: TableId) -> Self {
        Self {
            table_id,
            pages: HashMap::new(),
        }
    }

    /// A record with the contents of the page.
    fn touch(&mut self, page_id: PageId, lsn: Lsn) {
        self.add(page_id, (self.table_id, lsn));
    }

    /// The build has taken a free page. Until its first image, the page has the contents of the
    /// former owner, which can be any table. So the log may end here without any damage.
    fn reserve(&mut self, page_id: PageId, lsn: Lsn) {
        self.add(page_id, (TableId(0), lsn));
    }

    fn add(&mut self, page_id: PageId, last: (TableId, Lsn)) {
        let entry = self.pages.entry(page_id).or_insert(last);
        if entry.1 < last.1 {
            *entry = last;
        }
    }
}

fn recover_free_list(
    disk: &DiskManager,
    wal: &WalManager,
    next_page_id: u32,
    checkpoint: &MetaPageData,
    retired_pages: HashMap<PageId, (TableId, Lsn)>,
    new_free: &[PageId],
) -> Result<()> {
    // Redo may have overwritten the checkpoint's head (and its next link)
    // with an image for a later owner. Rebuild from surviving pages and WAL
    // retirements now that the final ownership of every page is known.
    let mut free_pages = if !checkpoint.free_list_head.is_none() {
        disk.find_free_pages(&retired_pages)?
    } else {
        Vec::new()
    };
    let found: HashSet<_> = free_pages.iter().map(|&(page_id, _)| page_id).collect();
    let new_free = new_free
        .iter()
        .filter(|id| !retired_pages.contains_key(id) && !found.contains(id));
    free_pages.extend(new_free.map(|&page_id| (page_id, Lsn::ZERO)));
    for (&page_id, &(table_id, drop_lsn)) in &retired_pages {
        let free_lsn = match disk.read_page(page_id) {
            Ok(page) => {
                let header = PageHeader::read_from(&page, Some(page_id))?;
                if header.page_type == PageType::Free {
                    header.lsn.max(drop_lsn)
                } else if header.lsn > drop_lsn {
                    continue;
                } else if header.table_id == table_id || table_id == TableId(0) {
                    // Nobody owned the page any more when 0 was logged, or an index build had
                    // just taken it.
                    drop_lsn
                } else {
                    return Err(Error::CorruptPage {
                        page_id,
                        reason: "retired page belongs to a different table".into(),
                    });
                }
            }
            // The checksummed drop frame provides the page's retirement
            // independently of whether a previous free-page write tore.
            Err(Error::CorruptPage { .. }) => drop_lsn,
            Err(error) => return Err(error),
        };
        free_pages.push((page_id, free_lsn));
    }
    free_pages.sort_unstable_by_key(|&(page_id, _)| page_id);
    let free_count = free_pages.len() as u32;
    let mut free_list_head = PageId::NONE;
    let mut rewrites = Vec::new();
    for (page_id, lsn) in free_pages {
        let link_matches = disk.read_page(page_id).is_ok_and(|page| {
            PageHeader::read_from(&page, Some(page_id)).is_ok_and(|header| {
                header.page_type == PageType::Free
                    && header.lsn == lsn
                    && read_free_page_next(&page) == free_list_head
            })
        });
        // The last checkpoint has synced the older ones. A page without an LSN was given back before
        // anything used it, maybe later than that.
        let is_saved = lsn != Lsn::ZERO && lsn <= checkpoint.lsn;
        if !link_matches || !is_saved {
            rewrites.push((page_id, free_list_head, lsn));
        }
        free_list_head = page_id;
    }

    if !rewrites.is_empty() {
        // A DropTable record already protects its retired pages, and an abandoned index
        // build's retirement is recomputed from its (still intact) build records on every
        // recovery, so both are idempotent without an extra redo source. A checkpointed
        // free page has no such source if recovery tears while relinking it. One record names all
        // of them. Their images would make the log larger than the database may be.
        let pages: Vec<PageId> = rewrites
            .iter()
            .map(|&(page_id, ..)| page_id)
            .filter(|page_id| !retired_pages.contains_key(page_id))
            .collect();
        let mut relinked = None;
        if !pages.is_empty() {
            relinked = Some(wal.append(
                TxnId::NONE,
                WalRecord::FreePages {
                    table_id: TableId(0),
                    pages,
                },
            )?);
        }
        wal.flush_sync()?;
        let mut image = PageBuf::new(disk.page_size());
        for (page_id, next, mut lsn) in rewrites {
            if let Some(relinked) = relinked
                && !retired_pages.contains_key(&page_id)
            {
                lsn = relinked;
            }
            image.with_mut(|buf| init_free_page(buf, page_id, next, lsn));
            disk.write_page_prechecksummed(page_id, &image)?;
        }
    }
    disk.set_alloc_state(next_page_id, free_list_head, free_count);
    Ok(())
}

pub(crate) fn checkpoint_meta(frames: &[WalFrame]) -> Result<Option<(&[u8], MetaPageData)>> {
    for frame in frames.iter().rev() {
        if let WalRecord::PageImage {
            page_id: PageId::META,
            image,
        } = &frame.record
        {
            return Ok(Some((image, validate_checkpoint_meta(image, frame.lsn)?)));
        }
    }
    Ok(None)
}

/// Decode a checkpoint's `PageImage(META)` logged at `lsn`.
fn validate_checkpoint_meta(image: &[u8], lsn: Lsn) -> Result<MetaPageData> {
    validate_page_size(image.len())?;
    let meta = MetaPageData::read_from(image)?;
    if meta.page_size as usize != image.len() || meta.lsn != lsn {
        return Err(Error::CorruptPage {
            page_id: PageId::META,
            reason: "invalid checkpoint meta image".into(),
        });
    }
    Ok(meta)
}

fn load_page<'a>(
    disk: &DiskManager,
    cache: &'a mut HashMap<PageId, PageBuf>,
    page_id: PageId,
) -> Result<&'a mut PageBuf> {
    Ok(match cache.entry(page_id) {
        Entry::Occupied(entry) => entry.into_mut(),
        Entry::Vacant(entry) => entry.insert(disk.read_page(page_id)?),
    })
}

/// Bring a page to the state of `image`, unless it is newer. Returns whether that changed it. It has
/// to be written in any case.
fn apply_page_image(
    disk: &DiskManager,
    cache: &mut HashMap<PageId, PageBuf>,
    dirty: &mut HashSet<PageId>,
    page_id: PageId,
    image: &[u8],
    lsn: Lsn,
) -> Result<bool> {
    if image.len() != disk.page_size() {
        return Err(Error::CorruptPage {
            page_id,
            reason: "invalid WAL image length".into(),
        });
    }
    PageHeader::read_from(image, Some(page_id))?;
    validate_tree_page(image)?;
    dirty.insert(page_id);
    if let Ok(existing) = load_page(disk, cache, page_id)
        && PageHeader::read_lsn(existing) >= lsn
    {
        return Ok(false);
    }
    let mut page = PageBuf::from_bytes(image);
    page.with_mut(|bytes| {
        PageHeader::write_lsn(bytes, lsn);
        stamp_page_checksum(bytes);
    });
    cache.insert(page_id, page);
    Ok(true)
}

fn verify_update_owner(leaf: &PaxLeafMut<'_>, slot: u16, txn_id: TxnId) -> Result<()> {
    let page = leaf.as_ref();
    let slot = usize::from(slot);
    if !page.is_occupied(slot) || page.xmins()[slot] != txn_id.0 {
        return Err(Error::CorruptPage {
            page_id: page.page_id(),
            reason: "WAL update targets a different row version".into(),
        });
    }
    Ok(())
}

fn replay_columns(
    leaf: &mut PaxLeafMut<'_>,
    schema: &TableSchema,
    slot: u16,
    txn_id: TxnId,
    updates: &[(usize, Value)],
) -> Result<()> {
    verify_update_owner(leaf, slot, txn_id)?;
    for (col, value) in updates {
        let column = schema.columns.get(*col).ok_or_else(|| Error::CorruptPage {
            page_id: leaf.as_ref().page_id(),
            reason: "WAL update column is out of bounds".into(),
        })?;
        value.validate_for_column(column)?;
    }
    leaf.update_in_place(schema, slot, updates, &mut NoOverflowWriter)
}
