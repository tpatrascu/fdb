//! ARIES-inspired Crash Recovery (Analysis -> Redo -> Undo) and Checkpointing.

use std::collections::{HashMap, HashSet};

use crate::error::{Error, Result};
use crate::page::meta::{CatalogData, MetaPageData};
use crate::page::pax_leaf::{NoOverflowWriter, PaxLeafMut};
use crate::page::{PageBuf, PageHeader, stamp_page_checksum, validate_page_size};
use crate::storage::disk::DiskManager;
use crate::types::{Lsn, PageId, TableId, TableSchema, TxnId};
use crate::wal::manager::WalManager;
use crate::wal::record::{WalFrame, WalRecord};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecoveredTxnStatus {
    Committed(u64),
    Aborted,
}

#[derive(Debug)]
pub struct RecoveryResult {
    pub next_lsn: Lsn,
    pub next_txn_id: TxnId,
    pub next_commit_ts: u64,
    pub txn_statuses: HashMap<TxnId, RecoveredTxnStatus>,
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
    let mut max_lsn = meta.lsn.0.max(meta.checkpoint_lsn.0);

    // --- Phase 1: Analysis ---
    // Locate the latest Checkpoint record (if any) and reconstruct transaction outcomes.
    let mut txn_statuses: HashMap<TxnId, RecoveredTxnStatus> = HashMap::new();
    let mut seen_txns: HashSet<TxnId> = HashSet::new();

    for frame in &frames {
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
                committed_txns,
                aborted_txns,
            } => {
                if checkpoint_lsn.0 > max_lsn {
                    max_lsn = checkpoint_lsn.0;
                }
                next_txn_id = next_txn_id.max(ck_txn.0);
                next_commit_ts = next_commit_ts.max(*ck_ts);
                for &(tid, ts) in committed_txns {
                    txn_statuses.insert(tid, RecoveredTxnStatus::Committed(ts));
                }
                for &tid in aborted_txns {
                    txn_statuses.insert(tid, RecoveredTxnStatus::Aborted);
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

    // In-memory recovery page cache so Redo + Undo coalesce cleanly before flushing to disk.
    let mut page_cache: HashMap<PageId, PageBuf> = HashMap::new();
    let mut dirty_pages: HashSet<PageId> = HashSet::new();
    let mut schemas: HashMap<TableId, TableSchema> = HashMap::new();

    if let Ok(cat_buf) = disk.read_page(PageId::CATALOG)
        && let Ok(cat) = CatalogData::read_from(&cat_buf)
    {
        for entry in cat.tables {
            schemas.insert(entry.schema.table_id, entry.schema);
        }
        page_cache.insert(PageId::CATALOG, cat_buf);
    }

    fn load_page<'a>(
        disk: &DiskManager,
        pid: PageId,
        cache: &'a mut HashMap<PageId, PageBuf>,
    ) -> Result<&'a mut PageBuf> {
        if !cache.contains_key(&pid) {
            let buf = disk.read_page(pid)?;
            cache.insert(pid, buf);
        }
        Ok(cache.get_mut(&pid).unwrap())
    }

    // --- Phase 2: Redo ---
    let mut replayed = 0usize;
    let mut max_page_id_seen = meta.next_page_id;

    for frame in &frames {
        match &frame.record {
            WalRecord::PageImage { page_id: PageId::META, .. } => continue,
            WalRecord::PageImage { page_id, image } => {
                max_page_id_seen = max_page_id_seen.max(page_id.0 + 1);
                let should_apply = match page_cache.get(page_id) {
                    Some(existing) => PageHeader::read_lsn(existing) < frame.lsn,
                    None => match disk.read_page(*page_id) {
                        Ok(on_disk) => {
                            let apply = PageHeader::read_lsn(&on_disk) < frame.lsn;
                            page_cache.insert(*page_id, on_disk);
                            apply
                        }
                        Err(_) => true, // New page never flushed before crash
                    },
                };
                if should_apply {
                    let mut buf = PageBuf::from_bytes(image);
                    buf.with_mut(|b| {
                        PageHeader::write_lsn(b, frame.lsn);
                        stamp_page_checksum(b);
                    });
                    if *page_id == PageId::CATALOG
                        && let Ok(cat) = CatalogData::read_from(&buf)
                    {
                        for entry in cat.tables {
                            schemas.insert(entry.schema.table_id, entry.schema);
                        }
                    }
                    page_cache.insert(*page_id, buf);
                    dirty_pages.insert(*page_id);
                    replayed += 1;
                }
            }
            WalRecord::LeafSplit {
                left_page_id,
                right_page_id,
                left_image,
                right_image,
            } => {
                max_page_id_seen = max_page_id_seen
                    .max(left_page_id.0 + 1)
                    .max(right_page_id.0 + 1);
                for (pid, img) in [(*left_page_id, left_image), (*right_page_id, right_image)] {
                    let should_apply = match page_cache.get(&pid) {
                        Some(existing) => PageHeader::read_lsn(existing) < frame.lsn,
                        None => match disk.read_page(pid) {
                            Ok(on_disk) => {
                                let apply = PageHeader::read_lsn(&on_disk) < frame.lsn;
                                page_cache.insert(pid, on_disk);
                                apply
                            }
                            Err(_) => true,
                        },
                    };
                    if should_apply {
                        let mut buf = PageBuf::from_bytes(img);
                        buf.with_mut(|b| {
                            PageHeader::write_lsn(b, frame.lsn);
                            stamp_page_checksum(b);
                        });
                        page_cache.insert(pid, buf);
                        dirty_pages.insert(pid);
                        replayed += 1;
                    }
                }
            }
            WalRecord::InsertSlot {
                table_id,
                page_id,
                slot,
                row_id,
                weight,
                values,
            } => {
                let Some(schema) = schemas.get(table_id).cloned() else {
                    continue;
                };
                if let Ok(buf) = load_page(disk, *page_id, &mut page_cache)
                    && PageHeader::read_lsn(buf) < frame.lsn
                {
                    buf.with_mut(|b| -> Result<()> {
                        let mut leaf = PaxLeafMut::open(b)?;
                        let mut no_ovf = NoOverflowWriter;
                        // If a value exceeded overflow threshold, redo would have logged the
                        // Overflow PageImage earlier; for local/inline values insert directly.
                        let _ = leaf.insert_row_at_slot(
                            &schema,
                            *slot,
                            *row_id,
                            frame.txn_id,
                            TxnId::NONE,
                            *weight,
                            values,
                            &mut no_ovf,
                        );
                        leaf.set_lsn(frame.lsn);
                        stamp_page_checksum(b);
                        Ok(())
                    })?;
                    dirty_pages.insert(*page_id);
                    replayed += 1;
                }
            }
            WalRecord::UpdateInPlace {
                table_id,
                page_id,
                slot,
                new_values,
                ..
            } => {
                let Some(schema) = schemas.get(table_id).cloned() else {
                    continue;
                };
                if let Ok(buf) = load_page(disk, *page_id, &mut page_cache)
                    && PageHeader::read_lsn(buf) < frame.lsn
                {
                    let updates: Vec<(usize, _)> = new_values
                        .iter()
                        .cloned()
                        .enumerate()
                        .collect();
                    buf.with_mut(|b| -> Result<()> {
                        let mut leaf = PaxLeafMut::open(b)?;
                        let mut no_ovf = NoOverflowWriter;
                        let _ = leaf.update_in_place(&schema, *slot, &updates, &mut no_ovf);
                        leaf.set_lsn(frame.lsn);
                        stamp_page_checksum(b);
                        Ok(())
                    })?;
                    dirty_pages.insert(*page_id);
                    replayed += 1;
                }
            }
            WalRecord::UpdateWeight {
                page_id,
                slot,
                new_weight,
                ..
            } => {
                if let Ok(buf) = load_page(disk, *page_id, &mut page_cache)
                    && PageHeader::read_lsn(buf) < frame.lsn
                {
                    buf.with_mut(|b| -> Result<()> {
                        let mut leaf = PaxLeafMut::open(b)?;
                        leaf.set_weight(*slot, *new_weight);
                        leaf.set_lsn(frame.lsn);
                        stamp_page_checksum(b);
                        Ok(())
                    })?;
                    dirty_pages.insert(*page_id);
                    replayed += 1;
                }
            }
            WalRecord::MarkDeleted {
                page_id,
                slot,
                xmax,
                ..
            } => {
                if let Ok(buf) = load_page(disk, *page_id, &mut page_cache)
                    && PageHeader::read_lsn(buf) < frame.lsn
                {
                    buf.with_mut(|b| -> Result<()> {
                        let mut leaf = PaxLeafMut::open(b)?;
                        leaf.mark_deleted(*slot, *xmax);
                        leaf.set_lsn(frame.lsn);
                        stamp_page_checksum(b);
                        Ok(())
                    })?;
                    dirty_pages.insert(*page_id);
                    replayed += 1;
                }
            }
            WalRecord::ClearSlot {
                table_id,
                page_id,
                slot,
            } => {
                let Some(schema) = schemas.get(table_id).cloned() else {
                    continue;
                };
                if let Ok(buf) = load_page(disk, *page_id, &mut page_cache)
                    && PageHeader::read_lsn(buf) < frame.lsn
                {
                    buf.with_mut(|b| -> Result<()> {
                        let mut leaf = PaxLeafMut::open(b)?;
                        let mut freed = Vec::new();
                        leaf.clear_slot(&schema, *slot, &mut freed);
                        leaf.set_lsn(frame.lsn);
                        stamp_page_checksum(b);
                        Ok(())
                    })?;
                    dirty_pages.insert(*page_id);
                    replayed += 1;
                }
            }
            WalRecord::TxnCommit { .. }
            | WalRecord::TxnAbort { .. }
            | WalRecord::Checkpoint { .. } => {}
        }
    }

    // --- Phase 3: Undo uncommitted transactions in reverse LSN order ---
    if !uncommitted_txns.is_empty() {
        let mut undo_lsn = max_lsn;
        for frame in frames.iter().rev() {
            if !uncommitted_txns.contains(&frame.txn_id) {
                continue;
            }
            undo_lsn += 1;
            apply_undo_record(
                frame,
                Lsn(undo_lsn),
                &schemas,
                disk,
                &mut page_cache,
                &mut dirty_pages,
            )?;
        }
        max_lsn = undo_lsn;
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
    if let Some(image) = restore_meta {
        disk.write_page_prechecksummed(PageId::META, image)?;
    }
    disk.set_alloc_state(final_next_page_id, meta.free_list_head);
    disk.sync()?;

    let next_lsn = Lsn(max_lsn + 1);
    wal.set_next_lsn(next_lsn);

    Ok(RecoveryResult {
        next_lsn,
        next_txn_id: TxnId(next_txn_id),
        next_commit_ts,
        txn_statuses,
        replayed_records: replayed,
        undone_txns: uncommitted_txns.len(),
        truncated_corrupt_tail: had_corrupt_tail,
    })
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

fn apply_undo_record(
    frame: &WalFrame,
    undo_lsn: Lsn,
    schemas: &HashMap<TableId, TableSchema>,
    disk: &DiskManager,
    page_cache: &mut HashMap<PageId, PageBuf>,
    dirty_pages: &mut HashSet<PageId>,
) -> Result<()> {
    match &frame.record {
        WalRecord::InsertSlot {
            table_id,
            page_id,
            slot,
            ..
        } => {
            let Some(schema) = schemas.get(table_id) else {
                return Ok(());
            };
            if !page_cache.contains_key(page_id)
                && let Ok(buf) = disk.read_page(*page_id)
            {
                page_cache.insert(*page_id, buf);
            }
            if let Some(buf) = page_cache.get_mut(page_id) {
                buf.with_mut(|b| -> Result<()> {
                    let mut leaf = PaxLeafMut::open(b)?;
                    let s = *slot as usize;
                    if s < leaf.as_ref().slot_capacity()
                        && leaf.as_ref().is_occupied(s)
                        && leaf.as_ref().xmins()[s] == frame.txn_id.0
                    {
                        let mut freed = Vec::new();
                        leaf.clear_slot(schema, *slot, &mut freed);
                        leaf.set_lsn(undo_lsn);
                        stamp_page_checksum(b);
                    }
                    Ok(())
                })?;
                dirty_pages.insert(*page_id);
            }
        }
        WalRecord::MarkDeleted {
            page_id,
            slot,
            xmax,
            ..
        } => {
            if !page_cache.contains_key(page_id)
                && let Ok(buf) = disk.read_page(*page_id)
            {
                page_cache.insert(*page_id, buf);
            }
            if let Some(buf) = page_cache.get_mut(page_id) {
                buf.with_mut(|b| -> Result<()> {
                    let mut leaf = PaxLeafMut::open(b)?;
                    let s = *slot as usize;
                    if s < leaf.as_ref().slot_capacity()
                        && leaf.as_ref().is_occupied(s)
                        && leaf.as_ref().xmaxs()[s] == xmax.0
                    {
                        leaf.clear_xmax(*slot);
                        leaf.set_lsn(undo_lsn);
                        stamp_page_checksum(b);
                    }
                    Ok(())
                })?;
                dirty_pages.insert(*page_id);
            }
        }
        WalRecord::UpdateInPlace {
            table_id,
            page_id,
            slot,
            old_values,
            ..
        } => {
            let Some(schema) = schemas.get(table_id) else {
                return Ok(());
            };
            if !page_cache.contains_key(page_id)
                && let Ok(buf) = disk.read_page(*page_id)
            {
                page_cache.insert(*page_id, buf);
            }
            if let Some(buf) = page_cache.get_mut(page_id) {
                let updates: Vec<(usize, _)> = old_values.iter().cloned().enumerate().collect();
                buf.with_mut(|b| -> Result<()> {
                    let mut leaf = PaxLeafMut::open(b)?;
                    let mut no_ovf = NoOverflowWriter;
                    let _ = leaf.update_in_place(schema, *slot, &updates, &mut no_ovf);
                    leaf.set_lsn(undo_lsn);
                    stamp_page_checksum(b);
                    Ok(())
                })?;
                dirty_pages.insert(*page_id);
            }
        }
        WalRecord::UpdateWeight {
            page_id,
            slot,
            old_weight,
            ..
        } => {
            if !page_cache.contains_key(page_id)
                && let Ok(buf) = disk.read_page(*page_id)
            {
                page_cache.insert(*page_id, buf);
            }
            if let Some(buf) = page_cache.get_mut(page_id) {
                buf.with_mut(|b| -> Result<()> {
                    let mut leaf = PaxLeafMut::open(b)?;
                    leaf.set_weight(*slot, *old_weight);
                    leaf.set_lsn(undo_lsn);
                    stamp_page_checksum(b);
                    Ok(())
                })?;
                dirty_pages.insert(*page_id);
            }
        }
        _ => {}
    }
    Ok(())
}
