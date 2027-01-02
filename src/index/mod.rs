//! Secondary B+ tree indexes mapping order-preserving `(indexed_cols || RowId)` byte keys.
//!
//! Concurrency protocol mirrors `src/btree/mod.rs`:
//! - Reads and non-splitting writes acquire `smo_lock.read()` + per-page latches.
//! - Structural modifications (compaction, leaf/internal splits, page collection) acquire
//!   `smo_lock.write()`, making secondary B+ tree latching deadlock-free.

pub use fdb_query::index::key;

use std::cmp::Ordering::{Greater, Less};
use std::collections::{HashSet, VecDeque};
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};

use crate::btree::{admit_split, page_list_bytes};
use crate::error::{Error, Result};
use crate::exec::stop;
use crate::exec::storage::KeyRange;
use crate::index::key::{
    decode_entry_row_id, encoded_prefix_len, max_index_key_len, prefix_successor,
};
use crate::page::index_page::{IndexInternalMut, IndexInternalRef, IndexLeafMut, IndexLeafRef};
use crate::page::{Descent, PageBuf, PageHeader, PageType, stamp_page_checksum};
use crate::sql::index_keys::IndexOrder;
use crate::storage::buffer_pool::{BufferPool, LastLeaf, PageReadGuard};
use crate::types::{DataType, IndexDef, IndexId, Lsn, PageId, RowId, TableId, TxnId};
use crate::wal::record::WalRecord;

/// Live in-memory handle for a secondary B+ tree index.
pub struct IndexHandle {
    pub def: IndexDef,
    pub root_page_id: AtomicU32,
    pub smo_lock: RwLock<()>,
    structure_failed: AtomicBool,
    /// Whether writers check the index if it is unique. Not while `CREATE INDEX` fills it, because
    /// they cannot see all entries yet. Changes only while `Database::checkpoint_gate` is held for
    /// writing, so it stays the same during a write.
    enforced: AtomicBool,
    /// Snapshots before this commit can contain two rows with the same key of a unique index,
    /// because it was built later.
    unique_from: AtomicU64,
}

impl IndexHandle {
    #[cfg(test)]
    pub(crate) fn fail_split_for_test(&self) {
        self.structure_failed.store(true, Ordering::Release);
    }

    pub fn new(def: IndexDef, root_page_id: PageId) -> Self {
        Self {
            def,
            root_page_id: AtomicU32::new(root_page_id.0),
            smo_lock: RwLock::new(()),
            structure_failed: AtomicBool::new(false),
            enforced: AtomicBool::new(true),
            unique_from: AtomicU64::new(0),
        }
    }

    /// The handle of a new index that has no entries for the rows of its table yet.
    pub(crate) fn unfilled(def: IndexDef, root_page_id: PageId) -> Self {
        let handle = Self::new(def, root_page_id);
        handle.enforced.store(false, Ordering::Release);
        handle
    }

    /// Whether a writer must check that a key is free.
    #[inline]
    pub(crate) fn checks_unique(&self) -> bool {
        self.def.unique && self.enforced.load(Ordering::Acquire)
    }

    /// The caller holds `Database::checkpoint_gate` for writing.
    pub(crate) fn enforce(&self) {
        self.enforced.store(true, Ordering::Release);
    }

    pub(crate) fn unique_from(&self) -> u64 {
        self.unique_from.load(Ordering::Acquire)
    }

    pub(crate) fn set_unique_from(&self, commit_ts: u64) {
        self.unique_from.store(commit_ts, Ordering::Release);
    }

    #[inline]
    pub fn index_id(&self) -> IndexId {
        self.def.index_id
    }

    #[inline]
    pub fn table_id(&self) -> TableId {
        self.def.table_id
    }

    #[inline]
    pub fn root_page(&self) -> PageId {
        PageId(self.root_page_id.load(Ordering::Acquire))
    }

    pub(crate) fn ensure_structure_ready(&self) -> Result<()> {
        if self.structure_failed.load(Ordering::Acquire) {
            return Err(Error::RecoveryRequired(crate::error::RecoveryCause::Table(
                self.def.table_id,
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
pub struct IndexInsertOutcome {
    pub inserted: bool,
    pub root_changed: bool,
}

/// Begin a secondary index build: durably reserve `(table_id, index_id)` together with its
/// root page, then create and persist the initial empty `IndexLeaf` root page.
///
/// The `IndexBuildBegin` record is appended *before* the root page image, so every page this
/// build goes on to allocate is preceded in the log by a record naming the build that owns it.
/// Recovery relies on that ordering twice: to keep the `next_index_id` watermark past an
/// Allocate and initialize an empty secondary B+ tree root page (logged as `PageImage`).
pub fn init_empty_index_root(
    bp: &BufferPool,
    table_id: TableId,
    index_id: IndexId,
) -> Result<PageId> {
    let mut allocations = bp.disk().split_pages();
    let root_id = allocations.allocate()?;
    init_empty_index_root_at(bp, table_id, index_id, root_id)?;
    allocations.publish();
    Ok(root_id)
}

fn init_empty_index_root_at(
    bp: &BufferPool,
    table_id: TableId,
    index_id: IndexId,
    root_id: PageId,
) -> Result<()> {
    let mut buf = PageBuf::new(bp.page_size());
    buf.with_mut(|b| -> Result<()> {
        IndexLeafMut::init(
            b,
            root_id,
            table_id,
            index_id,
            PageId::NONE,
            PageId::NONE,
            None,
            Lsn::ZERO,
        )?;
        stamp_page_checksum(b);
        Ok(())
    })?;
    let lsn = bp.append_wal(TxnId::NONE, || WalRecord::PageImage {
        page_id: root_id,
        image: buf.as_slice().to_vec(),
    })?;
    buf.with_mut(|b| {
        PageHeader::write_lsn(b, lsn);
        stamp_page_checksum(b);
    });
    bp.replace_page(root_id, buf, lsn)?;
    Ok(())
}

/// identity whose build failed or whose index was dropped with its table (so a later index can
/// never inherit this incarnation's split records), and to reclaim the pages of a build that
/// never reached the durable catalog.
pub fn begin_index_build(bp: &BufferPool, table_id: TableId, index_id: IndexId) -> Result<PageId> {
    let mut allocations = bp.disk().split_pages();
    let root_id = allocations.allocate()?;
    bp.append_wal(TxnId::NONE, || WalRecord::IndexBuildBegin {
        table_id,
        index_id,
        root_page_id: root_id,
    })?;
    init_empty_index_root_at(bp, table_id, index_id, root_id)?;
    allocations.publish();
    Ok(root_id)
}

/// Descend from the root to the `IndexLeaf` responsible for `target`, recording internal path pages.
fn descend_to_leaf(
    bp: &BufferPool,
    index: &IndexHandle,
    target: &[u8],
) -> Result<(PageId, Vec<PageId>)> {
    index.ensure_structure_ready()?;
    descend_staged(bp, &StagedPages::new(index.root_page()), target)
}

/// Like [`descend_to_leaf`], in the tree as it will be with the `staged` pages.
fn descend_staged(
    bp: &BufferPool,
    staged: &StagedPages,
    target: &[u8],
) -> Result<(PageId, Vec<PageId>)> {
    let mut path = Vec::new();
    let (leaf_id, _) = fetch_leaf(bp, staged, target, |page_id| path.push(page_id))?;
    Ok((leaf_id, path))
}

/// Like [`descend_staged`], but keeps the latch of the leaf, unless that is staged. Calls `passed` for
/// each internal page.
fn fetch_leaf<'a>(
    bp: &'a BufferPool,
    staged: &StagedPages,
    target: &[u8],
    mut passed: impl FnMut(PageId),
) -> Result<(PageId, Option<PageReadGuard<'a>>)> {
    let mut cur = staged.root;
    let mut descent = Descent::default();
    loop {
        let mut guard = None;
        let page: &[u8] = match staged.get(cur) {
            Some(page) => page,
            None => guard.insert(bp.fetch_read(cur)?),
        };
        match PageHeader::read_from(page, Some(cur))?.page_type {
            PageType::IndexLeaf => return Ok((cur, guard)),
            PageType::IndexInternal => {
                let node = IndexInternalRef::new(page)?;
                descent.enter(cur, node.level())?;
                passed(cur);
                cur = node.find_child(target);
            }
            other => {
                return Err(Error::CorruptPage {
                    page_id: cur,
                    reason: format!(
                        "unexpected page type {:?} in secondary index descent",
                        other
                    ),
                });
            }
        }
    }
}

/// Changed copies of the pages of an index, before anything of the change is logged. Only the holder
/// of `smo_lock` for writing has them, so nobody changes the originals meanwhile.
struct StagedPages {
    /// The root with these pages.
    root: PageId,
    /// Each page once. There are never many.
    pages: Vec<(PageId, PageBuf)>,
}

impl StagedPages {
    fn new(root: PageId) -> Self {
        Self {
            root,
            pages: Vec::new(),
        }
    }

    fn get(&self, page_id: PageId) -> Option<&PageBuf> {
        let page = self.pages.iter().find(|(id, _)| *id == page_id);
        page.map(|(_, page)| page)
    }

    /// The page as it is with the changes so far, to change it further and [`Self::put`] it.
    fn copy(&self, bp: &BufferPool, page_id: PageId) -> Result<PageBuf> {
        Ok(match self.get(page_id) {
            Some(page) => PageBuf::from_bytes(page),
            None => PageBuf::from_bytes(&bp.fetch_read(page_id)?),
        })
    }

    fn put(&mut self, page_id: PageId, page: PageBuf) {
        match self.pages.iter_mut().find(|(id, _)| *id == page_id) {
            Some((_, old)) => *old = page,
            None => self.pages.push((page_id, page)),
        }
    }

    /// Log all pages in one record, and install them.
    fn publish(
        self,
        bp: &BufferPool,
        index: &IndexHandle,
        allocations: crate::storage::disk::SplitPages<'_>,
    ) -> Result<()> {
        let new_root = match self.root == index.root_page() {
            true => PageId::NONE,
            false => self.root,
        };
        let lsn = bp.append_wal(TxnId::NONE, || match self.pages.as_slice() {
            // It was compacted, and then there was room.
            [(page_id, page)] => WalRecord::PageImage {
                page_id: *page_id,
                image: page.to_vec(),
            },
            pages => WalRecord::IndexTreeSplit {
                table_id: index.table_id(),
                index_id: index.index_id(),
                new_root,
                pages: pages.iter().map(|(id, buf)| (*id, buf.to_vec())).collect(),
            },
        })?;
        allocations.publish();
        for (page_id, mut buf) in self.pages {
            buf.with_mut(|bytes| {
                PageHeader::write_lsn(bytes, lsn);
                stamp_page_checksum(bytes);
            });
            if let Err(err) = bp.replace_page(page_id, buf, lsn) {
                index.structure_failed.store(true, Ordering::Release);
                return Err(err);
            }
        }
        if !new_root.is_none() {
            index.root_page_id.store(new_root.0, Ordering::Release);
        }
        Ok(())
    }
}

/// Insert an encoded entry `(indexed_cols || row_id_be)` into `index` (idempotent).
pub fn index_insert(
    bp: &BufferPool,
    index: &IndexHandle,
    entry_key: &[u8],
) -> Result<IndexInsertOutcome> {
    check_key_len(bp, entry_key)?;

    // The entry is written before its record.
    bp.make_log_room()?;

    // Fast path: optimistic shared SMO lock + exclusive leaf latch.
    {
        let _smo = index.smo_lock.read().unwrap();
        let (leaf_id, _) = descend_to_leaf(bp, index, entry_key)?;
        let mut guard = bp.fetch_write(leaf_id)?;
        let res = guard.change(|b| IndexLeafMut::open(b)?.insert_key(entry_key));
        match res {
            Ok((false, _)) => {
                return Ok(IndexInsertOutcome {
                    inserted: false,
                    root_changed: false,
                });
            }
            Ok((true, old)) => {
                let record = WalRecord::IndexInsert {
                    table_id: index.table_id(),
                    index_id: index.index_id(),
                    page_id: leaf_id,
                    key: entry_key.to_vec(),
                    old,
                };
                guard.log_change(TxnId::NONE, record)?;
                return Ok(IndexInsertOutcome {
                    inserted: true,
                    root_changed: false,
                });
            }
            Err(Error::PageFull { .. }) => {
                // Fall through to exclusive SMO compaction/split path.
            }
            Err(e) => return Err(e),
        }
    }

    // Slow path: exclusive SMO lock for compaction and/or multi-level split.
    let _smo = index.smo_lock.write().unwrap();
    insert_under_smo_write(bp, index, entry_key)
}

fn insert_under_smo_write(
    bp: &BufferPool,
    index: &IndexHandle,
    entry_key: &[u8],
) -> Result<IndexInsertOutcome> {
    let (leaf_id, path) = descend_to_leaf(bp, index, entry_key)?;

    // Try direct insert or compaction first.
    {
        let mut guard = bp.fetch_write(leaf_id)?;
        let direct = guard.change(|b| IndexLeafMut::open(b)?.insert_key(entry_key));
        match direct {
            Ok((false, _)) => {
                return Ok(IndexInsertOutcome {
                    inserted: false,
                    root_changed: false,
                });
            }
            Ok((true, old)) => {
                let record = WalRecord::IndexInsert {
                    table_id: index.table_id(),
                    index_id: index.index_id(),
                    page_id: leaf_id,
                    key: entry_key.to_vec(),
                    old,
                };
                guard.log_change(TxnId::NONE, record)?;
                return Ok(IndexInsertOutcome {
                    inserted: true,
                    root_changed: false,
                });
            }
            Err(Error::PageFull { .. }) => {}
            Err(e) => return Err(e),
        }

        let dead = IndexLeafRef::new(&guard)?.dead_bytes();
        if dead > 0 {
            let _room = bp.admit(0, 1, 0)?;
            let mut compacted = IndexLeafRef::new(&guard)?.build_compacted(Lsn::ZERO)?;
            let compact_lsn = bp.append_wal(TxnId::NONE, || WalRecord::PageImage {
                page_id: leaf_id,
                image: compacted.as_slice().to_vec(),
            })?;
            compacted.with_mut(|b| {
                PageHeader::write_lsn(b, compact_lsn);
                stamp_page_checksum(b);
            });
            guard.replace_buf(compacted, compact_lsn);

            let after = guard.change(|b| IndexLeafMut::open(b)?.insert_key(entry_key));
            match after {
                Ok((false, _)) => {
                    return Ok(IndexInsertOutcome {
                        inserted: false,
                        root_changed: false,
                    });
                }
                Ok((true, old)) => {
                    let record = WalRecord::IndexInsert {
                        table_id: index.table_id(),
                        index_id: index.index_id(),
                        page_id: leaf_id,
                        key: entry_key.to_vec(),
                        old,
                    };
                    guard.log_change(TxnId::NONE, record)?;
                    return Ok(IndexInsertOutcome {
                        inserted: true,
                        root_changed: false,
                    });
                }
                Err(Error::PageFull { .. }) => {}
                Err(e) => return Err(e),
            }
        }
    }

    // Leaf is still full after compaction -> split the leaf (including `entry_key` directly!).
    let _room = admit_split(bp, path.len())?;
    let mut allocations = bp.disk().split_pages();
    let mut staged = StagedPages::new(index.root_page());
    split_staged_leaf(
        bp,
        index,
        &mut staged,
        &mut allocations,
        leaf_id,
        &path,
        entry_key,
    )?;
    let root_changed = staged.root != index.root_page();
    staged.publish(bp, index, allocations)?;
    // `split_with_insert` already placed `entry_key` into left or right leaf.
    Ok(IndexInsertOutcome {
        inserted: true,
        root_changed,
    })
}

/// Split a full leaf while adding `entry_key` to it, in `staged`.
fn split_staged_leaf(
    bp: &BufferPool,
    index: &IndexHandle,
    staged: &mut StagedPages,
    allocations: &mut crate::storage::disk::SplitPages<'_>,
    leaf_id: PageId,
    path: &[PageId],
    entry_key: &[u8],
) -> Result<()> {
    let right_page_id = allocations.allocate()?;
    let leaf = staged.copy(bp, leaf_id)?;
    let leaf = IndexLeafRef::new(&leaf)?;
    let next_leaf = leaf.next_leaf();
    let (split_key, left, right) = leaf.split_with_insert(right_page_id, entry_key, Lsn::ZERO)?;
    staged.put(leaf_id, left);
    staged.put(right_page_id, right);
    if !next_leaf.is_none() {
        let mut next = staged.copy(bp, next_leaf)?;
        next.with_mut(|buf| -> Result<()> {
            IndexLeafMut::open(buf)?.set_prev_leaf(right_page_id);
            Ok(())
        })?;
        staged.put(next_leaf, next);
    }
    plan_parent_insert(
        bp,
        index,
        path,
        leaf_id,
        split_key,
        right_page_id,
        staged,
        allocations,
    )
}

/// How many pages [`index_insert_sorted`] changes at most, unless a single split needs more.
pub(crate) const MAX_CHANGED_PAGES: usize = 16;

/// What [`index_insert_sorted`] has done.
#[derive(Debug, Default)]
pub(crate) struct SortedInsert {
    /// This many of the first entries are in the index now.
    pub(crate) taken: usize,
    pub(crate) changed_pages: usize,
}

/// Add the first of `entries`, which are sorted. The tree is the same as after an [`index_insert`]
/// for each, but every page that changes is logged once:
/// - If the entries that belong to the first leaf fit, one record has them.
/// - Otherwise, that leaf and the full ones after it are split, and one record has all pages.
///
/// Changes at most `max_pages` pages, which is at most [`MAX_CHANGED_PAGES`]. Takes nothing if that
/// is less and not enough for a split.
pub(crate) fn index_insert_sorted(
    bp: &BufferPool,
    index: &IndexHandle,
    entries: &[&[u8]],
    max_pages: usize,
) -> Result<SortedInsert> {
    let Some(&first) = entries.first() else {
        return Ok(SortedInsert::default());
    };
    debug_assert!(entries.is_sorted());
    // The entries are written before their record.
    bp.make_log_room()?;
    {
        let _smo = index.smo_lock.read().unwrap();
        let (leaf_id, _) = descend_to_leaf(bp, index, first)?;
        let mut guard = bp.fetch_write(leaf_id)?;
        let leaf = IndexLeafRef::new(&guard)?;
        let taken = entries_of_leaf(entries, leaf.high_key());
        let mut keys = Vec::new();
        let (mut room, mut log) = (leaf.free_bytes(), 0);
        let mut fits = true;
        for &key in &entries[..taken] {
            check_key_len(bp, key)?;
            // Versions of a row often have the same key, and writers may have added it before.
            if keys.last().is_some_and(|last| last == key) || leaf.search(key).is_ok() {
                continue;
            }
            match room.checked_sub(IndexLeafRef::entry_bytes(key)) {
                Some(left) => room = left,
                None => {
                    fits = false;
                    break;
                }
            }
            log += (size_of::<u16>() + key.len()) as u64;
            keys.push(key.to_vec());
        }
        if fits && keys.is_empty() {
            return Ok(SortedInsert {
                taken,
                changed_pages: 0,
            });
        }
        if fits {
            let _room = bp.admit(0, 1, log)?;
            let ((), old) = guard.change(|b| {
                let mut leaf = IndexLeafMut::open(b)?;
                for key in &keys {
                    leaf.insert_key(key)?;
                }
                Ok(())
            })?;
            let record = WalRecord::IndexInsertMany {
                table_id: index.table_id(),
                index_id: index.index_id(),
                page_id: leaf_id,
                keys,
                old,
            };
            guard.log_change(TxnId::NONE, record)?;
            return Ok(SortedInsert {
                taken,
                changed_pages: 1,
            });
        }
    }
    let _smo = index.smo_lock.write().unwrap();
    insert_sorted_under_smo_write(bp, index, entries, max_pages)
}

/// How many of the first entries belong to the leaf with this high key. The descent led there for
/// the first one, whatever the high key is.
fn entries_of_leaf(entries: &[&[u8]], high_key: Option<&[u8]>) -> usize {
    match high_key {
        Some(end) => entries.partition_point(|key| *key < end).max(1),
        None => entries.len(),
    }
}

fn check_key_len(bp: &BufferPool, key: &[u8]) -> Result<()> {
    let max = max_index_key_len(bp.page_size());
    if key.len() > max {
        return Err(Error::IndexKeyTooLarge {
            len: key.len(),
            max,
        });
    }
    Ok(())
}

/// Do on copies what [`insert_under_smo_write`] does for each entry, as long as the leaves are full.
fn insert_sorted_under_smo_write(
    bp: &BufferPool,
    index: &IndexHandle,
    entries: &[&[u8]],
    max_pages: usize,
) -> Result<SortedInsert> {
    index.ensure_structure_ready()?;
    let mut staged = StagedPages::new(index.root_page());
    let mut allocations = bp.disk().split_pages();
    // Set aside for what is staged.
    let mut rooms = Vec::new();
    let mut taken = 0;
    while taken < entries.len() {
        let (leaf_id, path) = descend_staged(bp, &staged, entries[taken])?;
        let mut page = staged.copy(bp, leaf_id)?;
        let end = taken + entries_of_leaf(&entries[taken..], IndexLeafRef::new(&page)?.high_key());
        let added = add_until_full(bp, &mut page, &entries[taken..end])?;
        if taken + added == end {
            // Without a split, a record with only the entries is smaller. But the first leaf was full
            // a moment ago.
            let is_first = staged.pages.is_empty();
            if is_first {
                rooms.push(bp.admit(0, 1, 0)?);
            }
            if is_first || staged.get(leaf_id).is_some() {
                staged.put(leaf_id, page);
                taken = end;
                continue;
            }
            break;
        }
        let key = entries[taken + added];
        let (new_pages, images) = split_need(bp, &staged, leaf_id, &page, &path, key)?;
        if staged.pages.len() + images > max_pages {
            if !staged.pages.is_empty() {
                // What fits into a leaf that is logged anyway is done.
                if staged.get(leaf_id).is_some() {
                    staged.put(leaf_id, page);
                    taken += added;
                }
                break;
            }
            if max_pages < MAX_CHANGED_PAGES {
                return Ok(SortedInsert::default());
            }
        }
        rooms.push(bp.admit(new_pages, images, 0)?);
        staged.put(leaf_id, page);
        split_staged_leaf(
            bp,
            index,
            &mut staged,
            &mut allocations,
            leaf_id,
            &path,
            key,
        )?;
        taken += added + 1;
    }
    let changed_pages = staged.pages.len();
    staged.publish(bp, index, allocations)?;
    Ok(SortedInsert {
        taken,
        changed_pages,
    })
}

/// Add entries to the copy of a leaf, which is compacted if that is necessary. Returns how many of
/// the first ones are in it.
fn add_until_full(bp: &BufferPool, page: &mut PageBuf, entries: &[&[u8]]) -> Result<usize> {
    let mut added = 0;
    loop {
        let full = page.with_mut(|b| -> Result<bool> {
            let mut leaf = IndexLeafMut::open(b)?;
            while let Some(key) = entries.get(added) {
                check_key_len(bp, key)?;
                match leaf.insert_key(key) {
                    Ok(_) => added += 1,
                    Err(Error::PageFull { .. }) => return Ok(true),
                    Err(err) => return Err(err),
                }
            }
            Ok(false)
        })?;
        let leaf = IndexLeafRef::new(page)?;
        if !full || leaf.dead_bytes() == 0 {
            return Ok(added);
        }
        *page = leaf.build_compacted(Lsn::ZERO)?;
    }
}

/// How many pages the split of a leaf for `key` adds to the index, and how many to `staged`. At most,
/// because the key that goes to the parent is not known yet.
fn split_need(
    bp: &BufferPool,
    staged: &StagedPages,
    leaf_id: PageId,
    page: &PageBuf,
    path: &[PageId],
    key: &[u8],
) -> Result<(usize, usize)> {
    let is_new = |page_id| usize::from(staged.get(page_id).is_none());
    let leaf = IndexLeafRef::new(page)?;
    let mut new_pages = 1;
    let mut changed = is_new(leaf_id);
    if !leaf.next_leaf().is_none() {
        changed += is_new(leaf.next_leaf());
    }
    let lens = leaf.slots().iter().map(|slot| usize::from(slot.len));
    let mut key_len = lens.fold(key.len(), usize::max);
    for &parent_id in path.iter().rev() {
        changed += is_new(parent_id);
        let parent = staged.copy(bp, parent_id)?;
        let parent = IndexInternalRef::new(&parent)?;
        if parent.can_insert(key_len) {
            return Ok((new_pages, new_pages + changed));
        }
        new_pages += 1;
        key_len = max_index_key_len(bp.page_size());
    }
    // A new root.
    new_pages += 1;
    Ok((new_pages, new_pages + changed))
}

#[allow(clippy::too_many_arguments)]
fn plan_parent_insert(
    bp: &BufferPool,
    index: &IndexHandle,
    path: &[PageId],
    mut left_child: PageId,
    mut key: Vec<u8>,
    mut right_child: PageId,
    staged: &mut StagedPages,
    allocations: &mut crate::storage::disk::SplitPages<'_>,
) -> Result<()> {
    let mut level = 1u16;
    for &parent_id in path.iter().rev() {
        let mut parent = staged.copy(bp, parent_id)?;
        if IndexInternalRef::new(&parent)?.can_insert(key.len()) {
            parent
                .with_mut(|buf| IndexInternalMut::open(buf)?.insert_separator(&key, right_child))?;
            staged.put(parent_id, parent);
            return Ok(());
        }

        let new_right_id = allocations.allocate()?;
        let (promoted, left, right) = IndexInternalRef::new(&parent)?.split_with_insert(
            new_right_id,
            &key,
            right_child,
            Lsn::ZERO,
        )?;
        staged.put(parent_id, left);
        staged.put(new_right_id, right);
        left_child = parent_id;
        key = promoted;
        right_child = new_right_id;
        level += 1;
    }

    let new_root_id = allocations.allocate()?;
    let mut root = PageBuf::new(bp.page_size());
    root.with_mut(|buf| -> Result<()> {
        let mut r = IndexInternalMut::init(
            buf,
            new_root_id,
            index.table_id(),
            index.index_id(),
            level,
            left_child,
            None,
            Lsn::ZERO,
        )?;
        r.insert_separator(&key, right_child)?;
        Ok(())
    })?;
    staged.put(new_root_id, root);
    staged.root = new_root_id;
    Ok(())
}

/// Delete an exact physical entry `(indexed_cols || row_id_be)` from `index` (idempotent).
pub fn index_delete(bp: &BufferPool, index: &IndexHandle, entry_key: &[u8]) -> Result<bool> {
    // The entry is removed before its record is written.
    bp.make_log_room()?;
    let _smo = index.smo_lock.read().unwrap();
    let (leaf_id, _) = descend_to_leaf(bp, index, entry_key)?;
    let mut guard = bp.fetch_write(leaf_id)?;
    let (deleted, old) = guard.change(|b| IndexLeafMut::open(b)?.delete_key(entry_key))?;
    if !deleted {
        return Ok(false);
    }
    let record = WalRecord::IndexDelete {
        table_id: index.table_id(),
        index_id: index.index_id(),
        page_id: leaf_id,
        key: entry_key.to_vec(),
        old,
    };
    guard.log_change(TxnId::NONE, record)?;
    Ok(true)
}

/// [`index_delete`] for many entries, which visits each leaf once.
pub(crate) fn index_delete_all(
    bp: &BufferPool,
    index: &IndexHandle,
    mut entry_keys: Vec<Vec<u8>>,
) -> Result<()> {
    entry_keys.sort_unstable();
    let mut keys = entry_keys.into_iter().peekable();
    while let Some(first) = keys.peek() {
        // Taken for each leaf, so that others get their turn.
        let _smo = index.smo_lock.read().unwrap();
        let (leaf_id, _) = descend_to_leaf(bp, index, first)?;
        let mut guard = bp.fetch_write(leaf_id)?;
        let end = IndexLeafRef::new(&guard)?.high_key().map(<[u8]>::to_vec);
        // The descent led here for the first key, whatever the high key is.
        let mut next = keys.next();
        while let Some(key) = next {
            let _room = bp.admit(0, 1, key.len() as u64)?;
            bp.make_log_room()?;
            let (deleted, old) = guard.change(|b| IndexLeafMut::open(b)?.delete_key(&key))?;
            if deleted {
                let record = WalRecord::IndexDelete {
                    table_id: index.table_id(),
                    index_id: index.index_id(),
                    page_id: leaf_id,
                    key,
                    old,
                };
                guard.log_change(TxnId::NONE, record)?;
            }
            next = keys.next_if(|key| end.as_ref().is_none_or(|end| key < end));
        }
    }
    Ok(())
}

/// The most keys that a cursor copies while it holds a latch.
const ENTRY_BUDGET: usize = 256;

#[derive(Debug, Clone)]
enum IndexScanPosition {
    At(Vec<u8>),
    After(Vec<u8>),
}

/// Resumes from the current root using byte keys, including across splits and pruning.
#[derive(Debug, Clone)]
pub(crate) struct IndexRangeCursor {
    next: Option<IndexScanPosition>,
}

impl IndexRangeCursor {
    pub(crate) fn new(lower: &[u8]) -> Self {
        Self {
            next: Some(IndexScanPosition::At(lower.to_vec())),
        }
    }

    /// The first key of the leaf that comes next, if none of it was read yet.
    pub(crate) fn leaf_start(&self) -> Option<&[u8]> {
        match &self.next {
            Some(IndexScanPosition::At(key)) => Some(key),
            _ => None,
        }
    }

    /// Some keys of the last leaf are still to come.
    pub(crate) fn is_inside_leaf(&self) -> bool {
        matches!(self.next, Some(IndexScanPosition::After(_)))
    }

    /// Copy at most one leaf's worth of keys, capped at 256 entries, per SMO acquisition.
    /// An empty chunk can advance past a pruned leaf; `None` means the range is exhausted.
    pub(crate) fn next_keys(
        &mut self,
        bp: &BufferPool,
        index: &IndexHandle,
        upper: Option<&[u8]>,
        max_entries: usize,
    ) -> Result<Option<Vec<Vec<u8>>>> {
        self.next_keys_of(bp, index, upper, max_entries, &mut LastLeaf::default())
    }

    /// [`Self::next_keys`], and tells `last` which leaf it was.
    fn next_keys_of(
        &mut self,
        bp: &BufferPool,
        index: &IndexHandle,
        upper: Option<&[u8]>,
        max_entries: usize,
        last: &mut LastLeaf,
    ) -> Result<Option<Vec<Vec<u8>>>> {
        let Some(position) = self.next.take() else {
            return Ok(None);
        };
        let (lower, exclusive) = match &position {
            IndexScanPosition::At(key) => (key.as_slice(), false),
            IndexScanPosition::After(key) => (key.as_slice(), true),
        };
        if upper.is_some_and(|upper| lower >= upper) {
            return Ok(None);
        }
        let entry_limit = max_entries.clamp(1, ENTRY_BUDGET);
        let _smo = index.smo_lock.read().unwrap();
        index.ensure_structure_ready()?;
        let staged = StagedPages::new(index.root_page());
        let (leaf_id, guard) = fetch_leaf(bp, &staged, lower, |_| {})?;
        let guard = guard.expect("no page is staged");
        let leaf = IndexLeafRef::new(&guard)?;
        if leaf.index_id() != index.index_id() || leaf.table_id() != index.table_id() {
            return Err(Error::CorruptPage {
                page_id: leaf_id,
                reason: "secondary index leaf belongs to a different index".into(),
            });
        }
        last.visit(leaf_id, &guard);
        let start = match leaf.search(lower) {
            Ok(slot) if exclusive => slot + 1,
            Ok(slot) | Err(slot) => slot,
        };
        let count = leaf.entry_count();
        // Grows as needed. Most ranges are those of a single key, and have one entry.
        let mut keys = Vec::new();
        for slot in start..count {
            let key = leaf.key_at(slot);
            if upper.is_some_and(|upper| key >= upper) {
                return Ok(Some(keys));
            }
            keys.push(key.to_vec());
            if keys.len() == entry_limit && slot + 1 < count {
                self.next = Some(IndexScanPosition::After(key.to_vec()));
                return Ok(Some(keys));
            }
        }

        // The exclusive high key is also the inclusive lower fence of the next leaf.
        // It advances the scan even when vacuum removed every entry on this leaf.
        match (leaf.next_leaf().is_none(), leaf.high_key()) {
            (true, None) => {}
            (false, Some(fence)) if fence > lower => {
                if upper.is_none_or(|upper| fence < upper) {
                    self.next = Some(IndexScanPosition::At(fence.to_vec()));
                }
            }
            _ => {
                return Err(Error::CorruptPage {
                    page_id: leaf_id,
                    reason: "invalid secondary index leaf fence".into(),
                });
            }
        }
        Ok(Some(keys))
    }
}

/// Like [`IndexRangeCursor`], from the last key to the first one.
#[derive(Debug, Clone)]
struct ReverseCursor {
    /// The keys below this one are still to come. `None` is the end of the index.
    below: Option<Vec<u8>>,
    finished: bool,
}

impl ReverseCursor {
    /// Copy the last keys of one leaf at most, as [`IndexRangeCursor::next_keys`] does it.
    ///
    /// Each call starts at the root. The leaves have no usable link to the one before them, because
    /// that can be split or removed between two calls. The last separator left of the path is the
    /// lower fence of the leaf. All keys below it are in other leaves, and it is below all keys that
    /// were returned, so the cursor always gets on.
    fn next_keys(
        &mut self,
        bp: &BufferPool,
        index: &IndexHandle,
        lower: &[u8],
        max_entries: usize,
    ) -> Result<Option<Vec<Vec<u8>>>> {
        if self.finished
            || self
                .below
                .as_ref()
                .is_some_and(|below| *below.as_slice() <= *lower)
        {
            return Ok(None);
        }
        let below = self.below.take();
        // Until the end of this function, also if there is an error.
        self.finished = true;
        let entry_limit = max_entries.clamp(1, ENTRY_BUDGET);
        index.ensure_structure_ready()?;
        let _smo = index.smo_lock.read().unwrap();
        let mut page_id = index.root_page();
        let mut descent = Descent::default();
        let mut fence: Option<Vec<u8>> = None;
        let guard = loop {
            let guard = bp.fetch_read(page_id)?;
            if PageHeader::read_from(&guard, Some(page_id))?.page_type == PageType::IndexLeaf {
                break guard;
            }
            let node = IndexInternalRef::new(&guard)?;
            descent.enter(page_id, node.level())?;
            let child = match &below {
                Some(below) => node.child_below(below),
                None => node.entry_count(),
            };
            if child > 0 {
                fence = Some(node.key_at(child - 1).to_vec());
            }
            page_id = node.nth_child(child);
        };
        let leaf = IndexLeafRef::new(&guard)?;
        if leaf.index_id() != index.index_id() || leaf.table_id() != index.table_id() {
            return Err(Error::CorruptPage {
                page_id,
                reason: "secondary index leaf belongs to a different index".into(),
            });
        }
        let end = match &below {
            Some(below) => leaf.lower_bound(below),
            None => leaf.entry_count(),
        };
        let mut keys = Vec::with_capacity(entry_limit.min(end));
        for slot in (0..end).rev() {
            let key = leaf.key_at(slot);
            if key < lower {
                return Ok(Some(keys));
            }
            keys.push(key.to_vec());
            if keys.len() == entry_limit && slot > 0 {
                self.below = Some(key.to_vec());
                self.finished = false;
                return Ok(Some(keys));
            }
        }
        if let Some(fence) = fence.filter(|fence| fence.as_slice() > lower) {
            self.below = Some(fence);
            self.finished = false;
        }
        Ok(Some(keys))
    }
}

/// The keys of one range of an index, in one of both directions.
#[derive(Debug, Clone)]
struct RangeKeys {
    range: KeyRange,
    cursor: RangeCursor,
}

#[derive(Debug, Clone)]
enum RangeCursor {
    Forward(IndexRangeCursor),
    Backward(ReverseCursor),
}

impl RangeKeys {
    fn new(range: KeyRange, reverse: bool) -> Self {
        let cursor = match reverse {
            false => RangeCursor::Forward(IndexRangeCursor::new(&range.0)),
            true => RangeCursor::Backward(ReverseCursor {
                below: range.1.clone(),
                finished: false,
            }),
        };
        Self { range, cursor }
    }

    /// `None` after the last key. There can be empty chunks before that.
    fn next_keys(
        &mut self,
        bp: &BufferPool,
        index: &IndexHandle,
        max_entries: usize,
    ) -> Result<Option<Vec<Vec<u8>>>> {
        let (lower, upper) = &self.range;
        match &mut self.cursor {
            RangeCursor::Forward(cursor) => {
                cursor.next_keys(bp, index, upper.as_deref(), max_entries)
            }
            RangeCursor::Backward(cursor) => cursor.next_keys(bp, index, lower, max_entries),
        }
    }

    /// `false` if there are no more keys. Reads one at most, and leaves the cursor where it is. After
    /// some empty leaves it gives up and returns `true`.
    fn may_have_more(&self, bp: &BufferPool, index: &IndexHandle) -> Result<bool> {
        const LEAVES: usize = 4;
        let mut ahead = self.clone();
        for _ in 0..LEAVES {
            match ahead.next_keys(bp, index, 1)? {
                None => return Ok(false),
                Some(keys) if !keys.is_empty() => return Ok(true),
                Some(_) => {}
            }
        }
        Ok(true)
    }
}

/// The keys of several ranges of an index in one [`IndexOrder`].
pub(crate) struct OrderedKeys {
    order: IndexOrder,
    /// The ranges that are not read yet, the next one last.
    waiting: Vec<KeyRange>,
    reading: Vec<ReadRange>,
    /// Keys that the caller gave back. They come first.
    returned: VecDeque<Vec<u8>>,
}

struct ReadRange {
    keys: RangeKeys,
    /// The length of the columns that are not compared.
    skipped: usize,
    next: VecDeque<Vec<u8>>,
}

impl OrderedKeys {
    /// `ranges` are in the order of the index and do not overlap. `types` are those of the key.
    pub(crate) fn new(
        mut ranges: Vec<KeyRange>,
        order: IndexOrder,
        types: &[DataType],
    ) -> Result<Self> {
        if !order.reverse {
            ranges.reverse();
        }
        let mut reading = Vec::new();
        if order.after > 0 && ranges.len() > 1 {
            for range in ranges.drain(..) {
                let columns = types.get(..order.after);
                let skipped = columns.and_then(|types| encoded_prefix_len(&range.0, types));
                let skipped = skipped.ok_or_else(|| {
                    Error::SqlExec(
                        "a merged range of an index does not fix its first columns".into(),
                    )
                })?;
                reading.push(ReadRange {
                    keys: RangeKeys::new(range, order.reverse),
                    skipped,
                    next: VecDeque::new(),
                });
            }
        }
        Ok(Self {
            order,
            waiting: ranges,
            reading,
            returned: VecDeque::new(),
        })
    }

    /// The next keys, `max_entries` at most. `None` after the last one. There can be empty chunks
    /// before that.
    pub(crate) fn next_keys(
        &mut self,
        bp: &BufferPool,
        index: &IndexHandle,
        max_entries: usize,
    ) -> Result<Option<Vec<Vec<u8>>>> {
        if !self.returned.is_empty() {
            let count = max_entries.clamp(1, self.returned.len());
            return Ok(Some(self.returned.drain(..count).collect()));
        }
        if self.reading.is_empty() {
            let Some(range) = self.waiting.pop() else {
                return Ok(None);
            };
            self.reading.push(ReadRange {
                keys: RangeKeys::new(range, self.order.reverse),
                skipped: 0,
                next: VecDeque::new(),
            });
        }
        if let [range] = &mut self.reading[..]
            && range.next.is_empty()
        {
            let keys = range.keys.next_keys(bp, index, max_entries)?;
            if keys.is_none() {
                self.reading.clear();
                // The next range, if there is one.
                return Ok((!self.waiting.is_empty()).then(Vec::new));
            }
            return Ok(keys);
        }
        self.merge(bp, index, max_entries).map(Some)
    }

    fn merge(
        &mut self,
        bp: &BufferPool,
        index: &IndexHandle,
        max_entries: usize,
    ) -> Result<Vec<Vec<u8>>> {
        /// Keys that are read ahead for each range.
        const AHEAD: usize = 32;
        let mut merged = Vec::new();
        while merged.len() < max_entries.clamp(1, ENTRY_BUDGET) {
            let mut at = 0;
            while let Some(range) = self.reading.get_mut(at) {
                if range.next.is_empty() {
                    match range.keys.next_keys(bp, index, max_entries.min(AHEAD))? {
                        Some(keys) => range.next.extend(keys),
                        None => {
                            self.reading.swap_remove(at);
                        }
                    }
                    continue;
                }
                at += 1;
            }
            let first = (0..self.reading.len()).reduce(|best, at| {
                let (a, b) = (&self.reading[best], &self.reading[at]);
                let order = a.next[0][a.skipped..].cmp(&b.next[0][b.skipped..]);
                match order == (if self.order.reverse { Less } else { Greater }) {
                    true => at,
                    false => best,
                }
            });
            let Some(first) = first else {
                break;
            };
            merged.extend(self.reading[first].next.pop_front());
        }
        Ok(merged)
    }

    /// Keys that the caller did not use, which are the next ones again.
    pub(crate) fn give_back(&mut self, keys: impl DoubleEndedIterator<Item = Vec<u8>>) {
        for key in keys.rev() {
            self.returned.push_front(key);
        }
    }

    /// `false` if there are no more keys. Reads one of each range at most, and leaves all where they
    /// are.
    pub(crate) fn may_have_more(&self, bp: &BufferPool, index: &IndexHandle) -> Result<bool> {
        if !self.returned.is_empty() || self.reading.iter().any(|range| !range.next.is_empty()) {
            return Ok(true);
        }
        for range in &self.reading {
            if range.keys.may_have_more(bp, index)? {
                return Ok(true);
            }
        }
        for range in &self.waiting {
            if RangeKeys::new(range.clone(), false).may_have_more(bp, index)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

/// Position of one key in the tree: the chosen child and the child count of every internal
/// level, then the entry slot and the entry count of the leaf.
type KeyPosition = Vec<(usize, usize)>;

/// Walk from the root to a leaf, choosing a child of every internal page, and pass the leaf to
/// `at_leaf`, which returns the entry slot. Reads one page per level.
fn locate(
    bp: &BufferPool,
    index: &IndexHandle,
    mut child: impl FnMut(&IndexInternalRef<'_>) -> usize,
    at_leaf: impl FnOnce(&IndexLeafRef<'_>) -> usize,
) -> Result<KeyPosition> {
    index.ensure_structure_ready()?;
    let mut position = KeyPosition::new();
    let mut page_id = index.root_page();
    let mut descent = Descent::default();
    loop {
        let guard = bp.fetch_read(page_id)?;
        if PageHeader::read_from(&guard, Some(page_id))?.page_type == PageType::IndexLeaf {
            let leaf = IndexLeafRef::new(&guard)?;
            position.push((at_leaf(&leaf), leaf.entry_count()));
            return Ok(position);
        }
        let node = IndexInternalRef::new(&guard)?;
        descent.enter(page_id, node.level())?;
        let children = node.entry_count() + 1;
        let chosen = child(&node);
        position.push((chosen, children));
        page_id = node.nth_child(chosen);
    }
}

/// Entries before `position` inside the subtree rooted at its first level, and the entries of
/// that subtree, assuming that siblings are as full as the pages on the path.
fn entries_before(position: &[(usize, usize)]) -> (f64, f64) {
    position
        .iter()
        .rev()
        .fold((0.0, 1.0), |(before, size), &(slot, count)| {
            (slot as f64 * size + before, count as f64 * size)
        })
}

/// Estimate the entries in `[lower, upper)` from two descents, without reading the leaves
/// between them. The count is exact when both keys fall on one leaf. Entries of old row
/// versions are included, as an index scan visits them too.
pub(crate) fn estimate_range_entries(
    bp: &BufferPool,
    index: &IndexHandle,
    lower: &[u8],
    upper: Option<&[u8]>,
) -> Result<f64> {
    let _smo = index.smo_lock.read().unwrap();
    let find = |key: Option<&[u8]>| {
        locate(
            bp,
            index,
            |node| key.map_or(node.entry_count(), |key| node.child_index(key)),
            |leaf| match key.map(|key| leaf.search(key)) {
                Some(Ok(slot) | Err(slot)) => slot,
                None => leaf.entry_count(),
            },
        )
    };
    let (low, high) = (find(Some(lower))?, find(upper)?);
    let Some(fork) = low.iter().zip(&high).position(|(l, h)| l.0 != h.0) else {
        return Ok(0.0);
    };
    let (low_before, low_size) = entries_before(&low[fork + 1..]);
    let (high_before, high_size) = entries_before(&high[fork + 1..]);
    let between = (high[fork].0 as f64 - low[fork].0 as f64 - 1.0).max(0.0);
    let typical = (low_size + high_size) / 2.0;
    Ok((low_size - low_before + between * typical + high_before).max(0.0))
}

/// Leaves read to estimate distinct keys, spread evenly over the key space.
const NDV_SAMPLE_LEAVES: usize = 8;

/// Estimate `(entries, distinct values)` of the first `types.len()` key columns.
pub(crate) fn estimate_prefix_ndv(
    bp: &BufferPool,
    index: &IndexHandle,
    types: &[DataType],
) -> Result<(f64, f64)> {
    let estimate = sample_prefix_ndv(bp, index, types)?;
    Ok((estimate.entries, estimate.distinct))
}

pub(crate) struct PrefixNdv {
    pub entries: f64,
    pub distinct: f64,
    /// Neighbours that were compared. With more of them, the estimate is better.
    pub pairs: usize,
}

/// Estimate the distinct values of the first `types.len()` key columns.
///
/// Entries are sorted, so the share of neighbours on a leaf that differ is an estimate of
/// distinct values per entry.
pub(crate) fn sample_prefix_ndv(
    bp: &BufferPool,
    index: &IndexHandle,
    types: &[DataType],
) -> Result<PrefixNdv> {
    let _smo = index.smo_lock.read().unwrap();
    let (mut entries, mut pairs, mut changes) = (0.0f64, 0usize, 0usize);
    let mut leaf_prefixes = HashSet::new();
    for sample in 0..NDV_SAMPLE_LEAVES {
        // Descend to the leaf at this fraction of the key space.
        let mut fraction = (sample as f64 + 0.5) / NDV_SAMPLE_LEAVES as f64;
        let position = locate(
            bp,
            index,
            |node| {
                let children = node.entry_count() + 1;
                let at = fraction * children as f64;
                let chosen = (at as usize).min(children - 1);
                fraction = at - chosen as f64;
                chosen
            },
            |leaf| {
                let prefix = |slot: usize| {
                    let key = leaf.key_at(slot);
                    &key[..key::encoded_prefix_len(key, types).unwrap_or(key.len())]
                };
                let count = leaf.entry_count();
                pairs += count.saturating_sub(1);
                let mut last = (count > 0).then(|| prefix(0));
                for slot in 1..count {
                    let next = Some(prefix(slot));
                    changes += usize::from(next != last);
                    last = next;
                }
                if count > 0 {
                    leaf_prefixes.insert(prefix(count / 2).to_vec());
                }
                0
            },
        )?;
        entries = entries.max(entries_before(&position).1);
        if position.iter().all(|&(_, count)| count <= 1) || position.len() == 1 {
            break;
        }
    }
    let scaled = entries * changes as f64 / pairs.max(1) as f64;
    Ok(PrefixNdv {
        entries,
        distinct: scaled.max(leaf_prefixes.len() as f64).max(1.0),
        pairs,
    })
}

/// Stream matching `RowId`s in the half-open byte range `[lower, upper)`.
/// Callback `on_row_id` runs without index locks and returns `Ok(false)` to stop early.
pub fn index_scan_range(
    bp: &BufferPool,
    index: &IndexHandle,
    lower: &[u8],
    upper: Option<&[u8]>,
    on_row_id: impl FnMut(RowId) -> Result<bool>,
) -> Result<()> {
    NearbyKeys::default().scan_range(bp, index, lower, upper, on_row_id)
}

/// Reads one range of an index after the other, and finds neighbours in the same copy of their leaf. See
/// [`LastLeaf`] for when this may be used.
#[derive(Default)]
pub(crate) struct NearbyKeys {
    last: LastLeaf,
}

impl NearbyKeys {
    /// Like [`index_scan_range`], always for the same `index`.
    pub(crate) fn scan_range(
        &mut self,
        bp: &BufferPool,
        index: &IndexHandle,
        lower: &[u8],
        upper: Option<&[u8]>,
        mut on_row_id: impl FnMut(RowId) -> Result<bool>,
    ) -> Result<()> {
        if let Some(page) = self.last.kept() {
            let leaf = IndexLeafRef::new(page)?;
            let count = leaf.entry_count();
            // The leaf does not know its lower fence, but that is not above its first key.
            let has_start = count > 0 && leaf.key_at(0) <= lower;
            let has_end = match (leaf.high_key(), upper) {
                (Some(fence), Some(upper)) => upper <= fence,
                (fence, _) => fence.is_none(),
            };
            if has_start && has_end {
                for slot in leaf.lower_bound(lower)..count {
                    let key = leaf.key_at(slot);
                    if upper.is_some_and(|upper| key >= upper)
                        || !on_row_id(decode_entry_row_id(key)?)?
                    {
                        break;
                    }
                }
                return Ok(());
            }
        }
        let mut cursor = IndexRangeCursor::new(lower);
        while let Some(keys) = cursor.next_keys_of(bp, index, upper, usize::MAX, &mut self.last)? {
            for key in keys {
                if !on_row_id(decode_entry_row_id(&key)?)? {
                    return Ok(());
                }
            }
        }
        Ok(())
    }
}

/// Lookup all `RowId`s matching an exact logical key prefix (`[prefix, prefix_successor(prefix))`).
pub fn index_lookup_prefix(
    bp: &BufferPool,
    index: &IndexHandle,
    prefix: &[u8],
) -> Result<Vec<RowId>> {
    let upper = prefix_successor(prefix);
    let mut out = Vec::new();
    index_scan_range(bp, index, prefix, upper.as_deref(), |rid| {
        out.push(rid);
        Ok(true)
    })?;
    Ok(out)
}

/// Delete dead entries from `index` and compact any leaf page whose `dead_bytes >= page_size / 8`.
pub(crate) fn prune_index_entries(
    bp: &BufferPool,
    index: &IndexHandle,
    dead_keys: &[Vec<u8>],
) -> Result<usize> {
    if dead_keys.is_empty() {
        return Ok(0);
    }
    let _smo = index.smo_lock.write().unwrap();
    let mut reclaimed = 0usize;
    let mut touched_leaves = HashSet::new();
    for key in dead_keys {
        let _room = bp.admit(0, 1, key.len() as u64)?;
        bp.make_log_room()?;
        let (leaf_id, _) = descend_to_leaf(bp, index, key)?;
        let mut guard = bp.fetch_write(leaf_id)?;
        let (deleted, old) = guard.change(|b| IndexLeafMut::open(b)?.delete_key(key))?;
        if deleted {
            let record = WalRecord::IndexDelete {
                table_id: index.table_id(),
                index_id: index.index_id(),
                page_id: leaf_id,
                key: key.clone(),
                old,
            };
            guard.log_change(TxnId::NONE, record)?;
            reclaimed += 1;
            touched_leaves.insert(leaf_id);
        }
    }

    let threshold = bp.page_size() / 8;
    for leaf_id in touched_leaves {
        let mut guard = bp.fetch_write(leaf_id)?;
        let dead = IndexLeafRef::new(&guard)?.dead_bytes();
        if dead >= threshold {
            let _room = match bp.admit(0, 1, 0) {
                // The next insert that needs the space takes it.
                Err(Error::DatabaseFull { .. }) => break,
                room => room?,
            };
            let mut compacted = IndexLeafRef::new(&guard)?.build_compacted(Lsn::ZERO)?;
            let lsn = bp.append_wal(TxnId::NONE, || WalRecord::PageImage {
                page_id: leaf_id,
                image: compacted.as_slice().to_vec(),
            })?;
            compacted.with_mut(|b| {
                PageHeader::write_lsn(b, lsn);
                stamp_page_checksum(b);
            });
            guard.replace_buf(compacted, lsn);
        }
    }
    Ok(reclaimed)
}

/// Free the empty ones of `leaves` leaves, beginning with that of the key `from`. Returns the
/// number of freed pages.
///
/// The leaf after them takes over their keys. So the last child of an internal page stays, unless
/// all are empty. Then the page goes too, in the same way.
pub(crate) fn free_empty_index_leaves(
    bp: &BufferPool,
    index: &IndexHandle,
    from: &[u8],
    leaves: usize,
) -> Result<usize> {
    let mut freed = Vec::new();
    let mut lsn = Lsn::ZERO;
    let result = {
        let _smo = index.smo_lock.write().unwrap();
        let _shield = stop::shield();
        unlink_empty_leaves(bp, index, from, leaves, &mut freed, &mut lsn)
    };
    // Every reader descends from the root while it holds `smo_lock`, so nobody can reach these
    // pages anymore.
    let _shield = stop::shield();
    if !freed.is_empty() {
        freed.sort_unstable();
        bp.retire_pages(&freed, lsn)?;
    }
    result?;
    Ok(freed.len())
}

/// The caller holds `smo_lock` for writing, so a leaf that is empty stays so.
fn unlink_empty_leaves(
    bp: &BufferPool,
    index: &IndexHandle,
    from: &[u8],
    mut leaves: usize,
    freed: &mut Vec<PageId>,
    lsn: &mut Lsn,
) -> Result<()> {
    let mut key = from.to_vec();
    while leaves > 0 {
        let (_, path) = descend_to_leaf(bp, index, &key)?;
        let Some(&parent_id) = path.last() else {
            return Ok(());
        };
        let (first, children) = {
            let guard = bp.fetch_read(parent_id)?;
            let parent = IndexInternalRef::new(&guard)?;
            (parent.child_index(&key), children(&parent))
        };
        let mut run = Vec::new();
        let mut end = None;
        for &child in children[first..].iter().take(leaves) {
            let guard = bp.fetch_read(child)?;
            let leaf = IndexLeafRef::new(&guard)?;
            end = leaf.high_key().map(<[u8]>::to_vec);
            if leaf.entry_count() > 0 {
                // Go on after it.
                leaves -= 1;
                break;
            }
            run.push(child);
        }
        leaves -= run.len();
        if !run.is_empty() {
            unlink_leaves(bp, index, &path, first, run, freed, lsn)?;
        }
        let Some(end) = end else {
            return Ok(());
        };
        key = end;
    }
    Ok(())
}

fn children(node: &IndexInternalRef<'_>) -> Vec<PageId> {
    (0..=node.entry_count())
        .map(|i| node.nth_child(i))
        .collect()
}

/// Unlink the adjacent empty leaves `run`. The first one is child `first` of the last page in
/// `path`.
fn unlink_leaves(
    bp: &BufferPool,
    index: &IndexHandle,
    path: &[PageId],
    first: usize,
    mut run: Vec<PageId>,
    freed: &mut Vec<PageId>,
    lsn: &mut Lsn,
) -> Result<()> {
    let corrupt = |page_id, reason: &str| Error::CorruptPage {
        page_id,
        reason: reason.into(),
    };
    let children_of = |page_id| -> Result<Vec<PageId>> {
        Ok(children(&IndexInternalRef::new(&bp.fetch_read(page_id)?)?))
    };

    // The page that loses children, which ones, and the pages between it and the leaves.
    let (&parent_id, above) = path.split_last().unwrap();
    let mut change = (parent_id, first..first + run.len());
    let mut inner = Vec::new();
    let count = children_of(parent_id)?.len();
    if change.1.end == count {
        // Without a leaf after them. If they are all that is left, look for a page above that has
        // something after this one.
        let mut heir = None;
        if run.len() == count {
            let mut child = parent_id;
            for &node_id in above.iter().rev() {
                inner.push(child);
                let siblings = children_of(node_id)?;
                let Some(at) = siblings.iter().position(|&id| id == child) else {
                    return Err(corrupt(node_id, "an index page is not where its keys are"));
                };
                if at + 1 < siblings.len() {
                    heir = Some((node_id, at..at + 1));
                }
                if siblings.len() > 1 {
                    break;
                }
                child = node_id;
            }
        }
        if let Some(heir) = heir {
            change = heir;
        } else {
            inner.clear();
            run.pop();
            change.1.end -= 1;
            if run.is_empty() {
                return Ok(());
            }
        }
    }
    let (node_id, gone) = change;
    let node = IndexInternalRef::new(&bp.fetch_read(node_id)?)?.without_children(gone)?;

    let (first, last) = (run[0], *run.last().unwrap());
    let left_id = IndexLeafRef::new(&bp.fetch_read(first)?)?.prev_leaf();
    let right_id = IndexLeafRef::new(&bp.fetch_read(last)?)?.next_leaf();
    let mut pages = vec![(node_id, node)];
    if right_id.is_none() {
        return Err(corrupt(last, "the last leaf of an index must stay"));
    }
    let mut right = PageBuf::from_bytes(&bp.fetch_read(right_id)?);
    right.with_mut(|buf| -> Result<()> {
        let mut leaf = IndexLeafMut::open(buf)?;
        if leaf.as_ref().prev_leaf() != last {
            return Err(corrupt(last, "an empty index leaf is not linked"));
        }
        leaf.set_prev_leaf(left_id);
        Ok(())
    })?;
    pages.push((right_id, right));
    if !left_id.is_none() {
        let mut left = PageBuf::from_bytes(&bp.fetch_read(left_id)?);
        left.with_mut(|buf| -> Result<()> {
            let mut leaf = IndexLeafMut::open(buf)?;
            if leaf.as_ref().next_leaf() != first {
                return Err(corrupt(first, "an empty index leaf is not linked"));
            }
            leaf.set_next_leaf(right_id);
            Ok(())
        })?;
        pages.push((left_id, left));
    }

    let mut retired = run;
    retired.append(&mut inner);
    retired.sort_unstable();
    let _room = bp.admit(0, pages.len(), page_list_bytes(&retired))?;
    let unlink_lsn = bp.append_wal(TxnId::NONE, || WalRecord::IndexTreeUnlink {
        table_id: index.table_id(),
        index_id: index.index_id(),
        pages: pages.iter().map(|(id, buf)| (*id, buf.to_vec())).collect(),
        retired: retired.clone(),
    })?;
    for (page_id, mut buf) in pages {
        buf.with_mut(|bytes| {
            PageHeader::write_lsn(bytes, unlink_lsn);
            stamp_page_checksum(bytes);
        });
        if let Err(err) = bp.replace_page(page_id, buf, unlink_lsn) {
            index.structure_failed.store(true, Ordering::Release);
            return Err(err);
        }
    }
    freed.append(&mut retired);
    *lsn = unlink_lsn;
    Ok(())
}

/// Collect all internal and leaf `PageId`s belonging to `index` in ascending order.
pub(crate) fn collect_index_pages(bp: &BufferPool, index: &IndexHandle) -> Result<Vec<PageId>> {
    let _smo = index.smo_lock.write().unwrap();
    index.ensure_structure_ready()?;
    collect_index_pages_from_root(bp, index.table_id(), index.index_id(), index.root_page())
}

/// Collect all internal and leaf `PageId`s belonging to `(table_id, index_id)` starting at
/// `root_page_id`, in ascending order.
pub(crate) fn collect_index_pages_from_root(
    bp: &BufferPool,
    table_id: TableId,
    index_id: IndexId,
    root_page_id: PageId,
) -> Result<Vec<PageId>> {
    index_pages(bp, table_id, index_id, root_page_id, false)
}

pub(crate) fn index_pages(
    bp: &BufferPool,
    table_id: TableId,
    index_id: IndexId,
    root: PageId,
    partial: bool,
) -> Result<Vec<PageId>> {
    let (mut pages, leaves) = build_pages(bp, table_id, index_id, root, partial)?;
    pages.extend(leaves);
    pages.sort_unstable();
    Ok(pages)
}

/// The root and internal pages must remain reachable until the final drop.
pub(crate) fn build_pages(
    bp: &BufferPool,
    table_id: TableId,
    index_id: IndexId,
    root_page_id: PageId,
    partial: bool,
) -> Result<(Vec<PageId>, Vec<PageId>)> {
    let mut stack = vec![(root_page_id, false)];
    let (mut upper, mut leaves) = (Vec::new(), Vec::new());
    let mut pages = HashSet::new();

    while let Some((pid, leaf)) = stack.pop() {
        stop::check()?;
        if pid.0 < 2 || !pages.insert(pid) {
            return Err(Error::CorruptPage {
                page_id: pid,
                reason: "invalid or repeated page in secondary index tree".into(),
            });
        }
        let guard = bp.fetch_read(pid)?;
        let hdr = PageHeader::read_from(&guard, Some(pid))?;
        // Only a level-one parent can refer to an already reclaimed page.
        // Never skip the root, internal pages or malformed pages of this owner.
        if partial
            && leaf
            && (hdr.table_id != table_id
                || hdr.page_type != PageType::IndexLeaf
                || IndexLeafRef::new(&guard)?.index_id() != index_id)
        {
            continue;
        }
        if hdr.table_id != table_id {
            return Err(Error::CorruptPage {
                page_id: pid,
                reason: "secondary index page belongs to a different table".into(),
            });
        }
        match hdr.page_type {
            PageType::IndexInternal => {
                let internal = IndexInternalRef::new(&guard)?;
                if internal.index_id() != index_id {
                    return Err(Error::CorruptPage {
                        page_id: pid,
                        reason: "secondary index internal page has mismatched index_id".into(),
                    });
                }
                upper.push(pid);
                let child_leaf = internal.level() == 1;
                stack.push((internal.leftmost_child(), child_leaf));
                for i in 0..internal.entry_count() {
                    stack.push((internal.child_at(i), child_leaf));
                }
            }
            PageType::IndexLeaf => {
                if pid == root_page_id {
                    upper.push(pid)
                } else {
                    leaves.push(pid)
                }
                let leaf = IndexLeafRef::new(&guard)?;
                if leaf.index_id() != index_id {
                    return Err(Error::CorruptPage {
                        page_id: pid,
                        reason: "secondary index leaf page has mismatched index_id".into(),
                    });
                }
            }
            other => {
                return Err(Error::CorruptPage {
                    page_id: pid,
                    reason: format!("unexpected page type {:?} in secondary index tree", other),
                });
            }
        }
    }

    upper.sort_unstable();
    leaves.sort_unstable();
    Ok((upper, leaves))
}
