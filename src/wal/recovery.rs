//! ARIES-inspired Crash Recovery (Analysis -> Redo -> Undo) and Checkpointing.

use std::collections::{HashMap, HashSet, hash_map::Entry};

use crate::error::{Error, Result};
use crate::page::index_page::{IndexLeafMut, index_page_owner};
use crate::page::meta::{CatalogData, MetaPageData};
use crate::page::pax_leaf::{NoOverflowWriter, PaxLeafMut};
use crate::page::{
    PageBuf, PageHeader, PageType, init_free_page, read_free_page_next, stamp_page_checksum,
    validate_page_size,
};
use crate::storage::disk::DiskManager;
use crate::types::{IndexId, Lsn, PageId, TableId, TableSchema, TxnId, Value};
use crate::wal::manager::WalManager;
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
            RecoveredCdcFrame::Txn { commit_ts, .. }
            | RecoveredCdcFrame::Ddl { commit_ts, .. } => *commit_ts,
        }
    }
}

#[derive(Debug)]
pub struct RecoveryResult {
    pub next_lsn: Lsn,
    pub next_txn_id: TxnId,
    pub next_commit_ts: u64,
    pub next_table_id: u32,
    pub next_index_id: u32,
    pub next_view_id: u32,
    pub cdc_flushed_commit_ts: u64,
    pub txn_statuses: HashMap<TxnId, RecoveredTxnStatus>,
    pub recovered_cdc_frames: Vec<RecoveredCdcFrame>,
    pub replayed_records: usize,
    pub undone_txns: usize,
    pub truncated_corrupt_tail: bool,
}

/// Run crash recovery over `data.pax` + `wal.log` before bringing the buffer pool online.
pub fn recover(disk: &DiskManager, wal: &WalManager) -> Result<RecoveryResult> {
    let (frames, valid_len, had_corrupt_tail) = wal.read_all_frames()?;
    if had_corrupt_tail {
        wal.truncate_to(valid_len)?;
    }

    let disk_meta = disk
        .read_page(PageId::META)
        .and_then(|buf| MetaPageData::read_from(&buf));
    let (meta, restore_meta) = match checkpoint_meta(&frames)? {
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
            (backup, Some(image))
        }
        _ => (disk_meta?, None),
    };
    let mut next_txn_id = meta.next_txn_id.0;
    let mut next_commit_ts = meta.next_commit_ts;
    let mut next_table_id = meta.next_table_id;
    let mut next_index_id = meta.next_index_id;
    let mut next_view_id = meta.next_view_id;
    let mut cdc_flushed_commit_ts = meta.cdc_flushed_commit_ts;
    let mut max_lsn = meta.lsn.0.max(meta.checkpoint_lsn.0);

    // --- Phase 1: Analysis ---
    // Locate the latest Checkpoint record (if any) and reconstruct transaction outcomes.
    let mut txn_statuses: HashMap<TxnId, RecoveredTxnStatus> = HashMap::new();
    let mut seen_txns: HashSet<TxnId> = HashSet::new();
    let mut raw_delta_chunks: HashMap<TxnId, Vec<(u32, bool, Vec<u8>)>> = HashMap::new();
    let mut recovered_ddls: Vec<(u64, Vec<u8>)> = Vec::new();

    for (frame_idx, frame) in frames.iter().enumerate() {
        if frame.lsn.0 > max_lsn {
            max_lsn = frame.lsn.0;
        }
        if !frame.txn_id.is_none() {
            seen_txns.insert(frame.txn_id);
            if frame.txn_id.0 >= next_txn_id {
                next_txn_id = frame.txn_id.0 + 1;
            }
        }
        match &frame.record {
            WalRecord::Checkpoint {
                checkpoint_lsn,
                next_txn_id: ck_txn,
                next_commit_ts: ck_ts,
                cdc_flushed_commit_ts: ck_cdc_ts,
                committed_txns,
                aborted_txns,
            } => {
                if checkpoint_lsn.0 > max_lsn {
                    max_lsn = checkpoint_lsn.0;
                }
                next_txn_id = next_txn_id.max(ck_txn.0);
                next_commit_ts = next_commit_ts.max(*ck_ts);
                cdc_flushed_commit_ts = cdc_flushed_commit_ts.max(*ck_cdc_ts);
                for &(tid, ts) in committed_txns {
                    txn_statuses.insert(tid, RecoveredTxnStatus::Committed(ts));
                }
                for &tid in aborted_txns {
                    txn_statuses.insert(tid, RecoveredTxnStatus::Aborted);
                }
            }
            WalRecord::LogicalDeltaChunk {
                seq,
                is_last,
                payload,
            } => {
                raw_delta_chunks
                    .entry(frame.txn_id)
                    .or_default()
                    .push((*seq, *is_last, payload.clone()));
            }
            WalRecord::LogicalDdl { commit_ts, payload } => {
                // `LogicalDdl` is always appended atomically immediately BEFORE its
                // committing `PageImage(CATALOG)` or `DropTable` frame in `append_batch`.
                // If that committing frame was torn/missing, discard this `LogicalDdl`.
                let ddl_committed = frames.get(frame_idx + 1).is_some_and(|next| {
                    matches!(
                        &next.record,
                        WalRecord::PageImage {
                            page_id: PageId::CATALOG,
                            ..
                        } | WalRecord::DropTable { .. }
                    )
                });
                if ddl_committed {
                    next_commit_ts = next_commit_ts.max(*commit_ts + 1);
                    recovered_ddls.push((*commit_ts, payload.clone()));
                }
            }
            WalRecord::TxnCommit { txn_id, commit_ts } => {
                txn_statuses.insert(*txn_id, RecoveredTxnStatus::Committed(*commit_ts));
                next_txn_id = next_txn_id.max(txn_id.0 + 1);
                next_commit_ts = next_commit_ts.max(*commit_ts + 1);
            }
            WalRecord::TxnAbort { txn_id } => {
                txn_statuses.insert(*txn_id, RecoveredTxnStatus::Aborted);
                next_txn_id = next_txn_id.max(txn_id.0 + 1);
            }
            _ => {}
        }
    }

    // Any transaction that wrote WAL records without a Commit/Abort record crashed in-flight.
    let mut uncommitted_txns: HashSet<TxnId> = HashSet::new();
    for &tid in &seen_txns {
        if !txn_statuses.contains_key(&tid) {
            uncommitted_txns.insert(tid);
            txn_statuses.insert(tid, RecoveredTxnStatus::Aborted);
        }
    }

    // Assemble committed logical CDC frames in strict `commit_ts` order (uncommitted/aborted
    // transactions' `LogicalDeltaChunk`s are discarded automatically).
    let mut recovered_cdc_frames: Vec<RecoveredCdcFrame> = Vec::new();
    for (txn_id, chunks) in raw_delta_chunks {
        let Some(&RecoveredTxnStatus::Committed(commit_ts)) = txn_statuses.get(&txn_id) else {
            continue;
        };
        let mut payloads = Vec::with_capacity(chunks.len());
        let mut saw_last = false;
        for (expected_seq, (seq, is_last, payload)) in chunks.into_iter().enumerate() {
            if seq != expected_seq as u32 || saw_last {
                return Err(Error::CorruptWal {
                    offset: 0,
                    reason: format!(
                        "non-contiguous LogicalDeltaChunk sequence for committed txn {}",
                        txn_id.0
                    ),
                });
            }
            saw_last = is_last;
            payloads.push(payload);
        }
        if !saw_last {
            return Err(Error::CorruptWal {
                offset: 0,
                reason: format!(
                    "committed txn {} is missing final LogicalDeltaChunk",
                    txn_id.0
                ),
            });
        }
        recovered_cdc_frames.push(RecoveredCdcFrame::Txn {
            commit_ts,
            txn_id,
            chunks: payloads,
        });
    }
    for (commit_ts, payload) in recovered_ddls {
        recovered_cdc_frames.push(RecoveredCdcFrame::Ddl { commit_ts, payload });
    }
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
    let mut dropped_indexes = HashMap::<IndexId, Lsn>::new();
    let mut retired_pages = HashMap::<PageId, (TableId, Lsn)>::new();
    // Every index identity this log mentions, with the pages attributed to it. Builds that
    // never reached the durable catalog are reclaimed once the final catalog is known.
    let mut index_builds = HashMap::<IndexId, IndexBuildTrace>::new();
    let mut replayed = 0usize;

    // A later full image includes all earlier changes to its page. Install images first
    // so slot records only replay against the page layout that originally received them.
    for frame in &frames {
        let images: &[(_, _)] = match &frame.record {
            WalRecord::PageImage {
                page_id: PageId::META,
                ..
            } => continue,
            WalRecord::PageImage { page_id, image } => {
                if apply_page_image(disk, &mut page_cache, *page_id, image, frame.lsn)? {
                    dirty_pages.insert(*page_id);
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
                if apply_page_image(disk, &mut page_cache, *page_id, image, frame.lsn)? {
                    dirty_pages.insert(*page_id);
                    replayed += 1;
                }
                max_page_id_seen = max_page_id_seen.max(page_id.0.saturating_add(1));
                // The record carries the chains the image stops referencing, so redo and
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
                next_table_id = next_table_id.max(table_id.0.saturating_add(1));
                if apply_page_image(
                    disk,
                    &mut page_cache,
                    PageId::CATALOG,
                    catalog_image,
                    frame.lsn,
                )? {
                    dirty_pages.insert(PageId::CATALOG);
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
                    PageId::CATALOG,
                    catalog_image,
                    frame.lsn,
                )? {
                    dirty_pages.insert(PageId::CATALOG);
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
                    .touch(*root_page_id, frame.lsn);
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
            _ => continue,
        };
        for (page_id, image) in images {
            if apply_page_image(disk, &mut page_cache, *page_id, image, frame.lsn)? {
                dirty_pages.insert(*page_id);
                replayed += 1;
            }
            max_page_id_seen = max_page_id_seen.max(page_id.0.saturating_add(1));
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
        for entry in &mut catalog.indexes {
            let owner = (entry.def.table_id, entry.def.index_id);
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
            entry.root_page_id = root;
            catalog.lsn = catalog.lsn.max(lsn);
            catalog_updated = true;
        }
    }
    let surviving_indexes: HashSet<IndexId> = catalog
        .indexes
        .iter()
        .map(|entry| entry.def.index_id)
        .collect();
    for &index_id in &surviving_indexes {
        next_index_id = next_index_id.max(index_id.0.saturating_add(1));
    }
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

    for frame in &frames {
        match &frame.record {
            WalRecord::IndexInsert {
                table_id,
                index_id,
                page_id,
                key,
            }
            | WalRecord::IndexDelete {
                table_id,
                index_id,
                page_id,
                key,
            } => {
                if dropped_tables
                    .get(table_id)
                    .is_some_and(|drop_lsn| frame.lsn < *drop_lsn)
                    || dropped_indexes
                        .get(index_id)
                        .is_some_and(|drop_lsn| frame.lsn < *drop_lsn)
                {
                    continue;
                }
                next_index_id = next_index_id.max(index_id.0.saturating_add(1));
                index_builds
                    .entry(*index_id)
                    .or_insert_with(|| IndexBuildTrace::new(*table_id))
                    .touch(*page_id, frame.lsn);
                let buf = load_page(disk, &mut page_cache, *page_id)?;
                if PageHeader::read_lsn(buf) >= frame.lsn {
                    continue;
                }
                let is_insert = matches!(&frame.record, WalRecord::IndexInsert { .. });
                buf.with_mut(|b| -> Result<()> {
                    let mut leaf = IndexLeafMut::open(b)?;
                    let page = leaf.as_ref();
                    if page.table_id() != *table_id || page.index_id() != *index_id {
                        return Err(Error::CorruptPage {
                            page_id: *page_id,
                            reason: "WAL index record does not match index leaf owner".into(),
                        });
                    }
                    if is_insert {
                        leaf.insert_key(key)?;
                    } else {
                        leaf.delete_key(key)?;
                    }
                    leaf.set_lsn(frame.lsn);
                    stamp_page_checksum(b);
                    Ok(())
                })?;
                dirty_pages.insert(*page_id);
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

        // The atomic drop record retires the whole table, including slot
        // changes that were never written to its data pages.
        if dropped_tables
            .get(&table_id)
            .is_some_and(|drop_lsn| frame.lsn < *drop_lsn)
        {
            continue;
        }
        let buf = load_page(disk, &mut page_cache, page_id)?;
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
                WalRecord::InsertSlot {
                    row_id,
                    values,
                    ..
                } => {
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
                WalRecord::ClearSlot { .. } => leaf.clear_slot(schema, slot, &mut Vec::new()),
                _ => unreachable!(),
            }
            leaf.set_lsn(frame.lsn);
            stamp_page_checksum(b);
            Ok(())
        })?;
        dirty_pages.insert(page_id);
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
    // ever written by one of three record types, and all three are attributed above:
    // `IndexTreeSplit` and `IndexInsert`/`IndexDelete` name their index directly, and a bare
    // `PageImage` (a build root or a leaf compaction) is attributed from the owner stored in
    // the image itself.
    for (index_id, trace) in index_builds {
        // A live index owns its pages; nothing else may retire them. A *dropped* index is not
        // skipped: its drop record retires only the pages the catalog knew about, so a build
        // that was abandoned before publication and whose table or index was later dropped
        // still needs its own pages accounted for. Per-page `or_insert` keeps a drop record's
        // retirement when both describe the same page.
        if surviving_indexes.contains(&index_id) {
            continue;
        }
        let table_id = trace.table_id;
        for (page_id, lsn) in trace.pages {
            retired_pages.entry(page_id).or_insert((table_id, lsn));
        }
    }

    // Undo is logical: versions created by aborted transactions are invisible, and
    // their deletes are ignored. Vacuum reclaims their storage by transaction ID.
    // Replaying old slot addresses backwards could overwrite a later row version.

    // Flush all dirty recovered pages to disk.
    for pid in dirty_pages {
        if let Some(buf) = page_cache.get_mut(&pid) {
            disk.write_page(pid, buf)?;
        }
    }

    // Ensure disk allocator knows about all recovered page IDs.
    let disk_pages = disk.num_pages_on_disk()?;
    let final_next_page_id = max_page_id_seen.max(disk_pages).max(2);
    if let Some(image) = restore_meta {
        disk.write_page_prechecksummed(PageId::META, image)?;
    }
    wal.set_next_lsn(Lsn(max_lsn + 1));
    if !retired_pages.is_empty() || (!meta.free_list_head.is_none() && max_lsn > meta.lsn.0) {
        recover_free_list(
            disk,
            wal,
            final_next_page_id,
            !meta.free_list_head.is_none(),
            retired_pages,
        )?;
    } else {
        disk.set_alloc_state(final_next_page_id, meta.free_list_head);
    }
    disk.sync()?;

    let next_lsn = Lsn(wal.current_lsn().0 + 1);

    Ok(RecoveryResult {
        next_lsn,
        next_txn_id: TxnId(next_txn_id),
        next_commit_ts,
        next_table_id,
        next_index_id,
        next_view_id,
        cdc_flushed_commit_ts,
        txn_statuses,
        recovered_cdc_frames,
        replayed_records: replayed,
        undone_txns: uncommitted_txns.len(),
        truncated_corrupt_tail: had_corrupt_tail,
    })
}

/// Pages attributed to one secondary index identity by the records in this log, with the last
/// LSN that wrote each page. Built for every index the log mentions so that recovery can both
/// keep `next_index_id` past identities whose catalog entry is gone and reclaim the pages of a
/// build that never became durable.
struct IndexBuildTrace {
    table_id: TableId,
    pages: HashMap<PageId, Lsn>,
}

impl IndexBuildTrace {
    fn new(table_id: TableId) -> Self {
        Self {
            table_id,
            pages: HashMap::new(),
        }
    }

    fn touch(&mut self, page_id: PageId, lsn: Lsn) {
        let entry = self.pages.entry(page_id).or_insert(lsn);
        *entry = (*entry).max(lsn);
    }
}

fn recover_free_list(
    disk: &DiskManager,
    wal: &WalManager,
    next_page_id: u32,
    had_checkpointed_free_pages: bool,
    retired_pages: HashMap<PageId, (TableId, Lsn)>,
) -> Result<()> {
    // Redo may have overwritten the checkpoint's head (and its next link)
    // with an image for a later owner. Rebuild from surviving pages and WAL
    // retirements now that the final ownership of every page is known.
    let mut free_pages = if had_checkpointed_free_pages {
        disk.find_free_pages(&retired_pages)?
    } else {
        Vec::new()
    };
    for (&page_id, &(table_id, drop_lsn)) in &retired_pages {
        let free_lsn = match disk.read_page(page_id) {
            Ok(page) => {
                let header = PageHeader::read_from(&page, Some(page_id))?;
                if header.page_type == PageType::Free {
                    header.lsn.max(drop_lsn)
                } else if header.lsn > drop_lsn {
                    continue;
                } else if header.table_id == table_id {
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
    let mut free_list_head = PageId::NONE;
    let mut rewrites = Vec::new();
    let mut image = PageBuf::new(disk.page_size());
    for (page_id, mut lsn) in free_pages {
        let link_matches = disk.read_page(page_id).is_ok_and(|page| {
            PageHeader::read_from(&page, Some(page_id)).is_ok_and(|header| {
                header.page_type == PageType::Free
                    && header.lsn == lsn
                    && read_free_page_next(&page) == free_list_head
            })
        });
        if !link_matches {
            // A DropTable record already protects its retired pages, and an abandoned index
            // build's retirement is recomputed from its (still intact) build records on every
            // recovery, so both are idempotent without an extra redo source. A checkpointed
            // free page has no such source if recovery tears while relinking it.
            if !retired_pages.contains_key(&page_id) {
                image.with_mut(|buf| init_free_page(buf, page_id, free_list_head, lsn));
                lsn = wal.append(
                    TxnId::NONE,
                    WalRecord::PageImage {
                        page_id,
                        image: image.to_vec(),
                    },
                )?;
            }
            rewrites.push((page_id, free_list_head, lsn));
        }
        free_list_head = page_id;
    }

    if !rewrites.is_empty() {
        wal.flush_sync()?;
        for (page_id, next, lsn) in rewrites {
            image.with_mut(|buf| init_free_page(buf, page_id, next, lsn));
            disk.write_page_prechecksummed(page_id, &image)?;
        }
    }
    disk.set_alloc_state(next_page_id, free_list_head);
    Ok(())
}

pub(crate) fn checkpoint_meta(frames: &[WalFrame]) -> Result<Option<(&[u8], MetaPageData)>> {
    for frame in frames.iter().rev() {
        if let WalRecord::PageImage {
            page_id: PageId::META,
            image,
        } = &frame.record
        {
            validate_page_size(image.len())?;
            let meta = MetaPageData::read_from(image)?;
            if meta.page_size as usize != image.len() || meta.lsn != frame.lsn {
                return Err(Error::CorruptPage {
                    page_id: PageId::META,
                    reason: "invalid checkpoint meta image".into(),
                });
            }
            return Ok(Some((image, meta)));
        }
    }
    Ok(None)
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

fn apply_page_image(
    disk: &DiskManager,
    cache: &mut HashMap<PageId, PageBuf>,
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
