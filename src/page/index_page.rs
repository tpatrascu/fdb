//! Slotted variable-length-key B+ tree pages (`IndexLeaf` and `IndexInternal`) for secondary indexes.
//!
//! Page Layout (both `IndexLeaf` and `IndexInternal`):
//! - Bytes `0..32`  : Common `PageHeader` (`table_id` = owning table, `page_type` = 6 or 7)
//! - Bytes `32..64` : Index Page Header (32 B):
//!     - `32..36` : `index_id: u32`
//!     - `36..38` : `entry_count: u16`
//!     - `38..40` : `level: u16` (`0` = leaf, `>= 1` = internal)
//!     - `40..44` : `prev_leaf` (leaf) or `leftmost_child` (internal): `PageId(u32)`
//!     - `44..48` : `next_leaf` (leaf) or `0` (internal): `PageId(u32)`
//!     - `48..52` : `free_end: u32` (lowest byte offset in downward-growing key heap)
//!     - `52..56` : `dead_bytes: u32` (reclaimable heap bytes from deletes)
//!     - `56..58` : `high_key_offset: u16`
//!     - `58..60` : `high_key_len: u16`
//!     - `60..62` : `high_key_flags: u16` (`0` = +∞ / no high key, `1` = high key present)
//!     - `62..64` : `reserved: u16`
//! - Bytes `64..`   : Sorted slot directory (`IndexLeafSlot` 4 B or `IndexInternalSlot` 8 B)
//! - Downward heap  : Variable-length key byte slices allocated downward from `page_size`

use std::cmp::Ordering;

use crate::error::{Error, Result};
use crate::page::btree_internal::{BTreeInternalRef, internal_max_keys};
use crate::page::{
    PageBuf, PageHeader, PageType, Pod, aligned_slice, aligned_slice_mut, stamp_page_checksum,
};
use crate::types::{IndexId, Lsn, PageId, TableId};

pub const INDEX_SLOTS_OFFSET: usize = 64;
const HIGH_KEY_PRESENT: u16 = 1;

#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct IndexLeafSlot {
    pub offset: u16,
    pub len: u16,
}

// SAFETY: #[repr(C)] with two u16 fields = 4 bytes, zero padding, all bit patterns valid.
unsafe impl Pod for IndexLeafSlot {}

#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct IndexInternalSlot {
    pub offset: u16,
    pub len: u16,
    pub child: u32,
}

// SAFETY: #[repr(C)] with u16 + u16 + u32 = 8 bytes, zero padding, all bit patterns valid.
unsafe impl Pod for IndexInternalSlot {}

fn read_high_key(buf: &[u8]) -> Option<&[u8]> {
    let flags = u16::from_le_bytes(buf[60..62].try_into().unwrap());
    if flags & HIGH_KEY_PRESENT == 0 {
        return None;
    }
    let off = u16::from_le_bytes(buf[56..58].try_into().unwrap()) as usize;
    let len = u16::from_le_bytes(buf[58..60].try_into().unwrap()) as usize;
    Some(&buf[off..off + len])
}

#[allow(clippy::too_many_arguments)]
fn write_index_header(
    buf: &mut [u8],
    page_type: PageType,
    page_id: PageId,
    table_id: TableId,
    index_id: IndexId,
    level: u16,
    prev_or_leftmost: PageId,
    next_leaf: PageId,
    high_key: Option<&[u8]>,
    lsn: Lsn,
) -> Result<()> {
    let page_size = buf.len();
    buf.fill(0);
    PageHeader {
        page_type,
        flags: 0,
        checksum: 0,
        page_id,
        table_id,
        lsn,
        schema_version: 0,
    }
    .write_to(buf);

    let mut free_end = page_size;
    let (hk_off, hk_len, hk_flags) = match high_key {
        Some(hk) => {
            if INDEX_SLOTS_OFFSET + hk.len() > page_size {
                return Err(Error::PageFull { page_id });
            }
            if hk.is_empty() {
                (0u16, 0u16, HIGH_KEY_PRESENT)
            } else {
                free_end -= hk.len();
                buf[free_end..free_end + hk.len()].copy_from_slice(hk);
                (free_end as u16, hk.len() as u16, HIGH_KEY_PRESENT)
            }
        }
        None => (0u16, 0u16, 0u16),
    };

    buf[32..36].copy_from_slice(&index_id.0.to_le_bytes());
    buf[36..38].copy_from_slice(&0u16.to_le_bytes());
    buf[38..40].copy_from_slice(&level.to_le_bytes());
    buf[40..44].copy_from_slice(&prev_or_leftmost.0.to_le_bytes());
    buf[44..48].copy_from_slice(&next_leaf.0.to_le_bytes());
    buf[48..52].copy_from_slice(&(free_end as u32).to_le_bytes());
    buf[52..56].copy_from_slice(&0u32.to_le_bytes());
    buf[56..58].copy_from_slice(&hk_off.to_le_bytes());
    buf[58..60].copy_from_slice(&hk_len.to_le_bytes());
    buf[60..62].copy_from_slice(&hk_flags.to_le_bytes());
    buf[62..64].copy_from_slice(&0u16.to_le_bytes());
    Ok(())
}

/// Read the owning `(TableId, IndexId)` of a secondary index page image without validating
/// the rest of its layout, returning `None` for any other page type.
///
/// `IndexLeaf` and `IndexInternal` keep `index_id` at the same offset, so recovery can
/// attribute a page image to the index that owns it before interpreting the page body.
pub fn index_page_owner(buf: &[u8]) -> Option<(TableId, IndexId)> {
    let hdr = PageHeader::read_from(buf, None).ok()?;
    match hdr.page_type {
        PageType::IndexLeaf | PageType::IndexInternal => Some((
            hdr.table_id,
            IndexId(u32::from_le_bytes(buf[32..36].try_into().unwrap())),
        )),
        _ => None,
    }
}

/// Check that all entries of an index page and its high key, or the entries of an internal page of a
/// table, lie within it. Everything that reads them relies on that. Leaves of tables have
/// [`PaxLeafRef::new`](crate::page::pax_leaf::PaxLeafRef::new) for this, and other pages pass.
///
/// Whoever gets a page from a file calls this once, because the checksum of a damaged page can be
/// right, for example after a defect in the program that wrote it.
pub(crate) fn validate_tree_page(buf: &[u8]) -> Result<()> {
    let hdr = PageHeader::read_from(buf, None)?;
    let corrupt = |reason: &str| Error::CorruptPage {
        page_id: hdr.page_id,
        reason: reason.into(),
    };
    let slot_len = match hdr.page_type {
        PageType::IndexLeaf => size_of::<IndexLeafSlot>(),
        PageType::IndexInternal => size_of::<IndexInternalSlot>(),
        PageType::BTreeInternal => {
            let node = BTreeInternalRef::new(buf)?;
            if node.key_count() > internal_max_keys(buf.len()) || node.level() == 0 {
                return Err(corrupt("an internal page has too many keys or no level"));
            }
            return Ok(());
        }
        _ => return Ok(()),
    };
    let field = |at: usize| usize::from(u16::from_le_bytes([buf[at], buf[at + 1]]));
    let slots_end = INDEX_SLOTS_OFFSET + field(36) * slot_len;
    let free_end = u32::from_le_bytes(buf[48..52].try_into().unwrap()) as usize;
    if slots_end > free_end || free_end > buf.len() {
        return Err(corrupt("index entries overlap or exceed the page"));
    }
    if (field(38) == 0) != (hdr.page_type == PageType::IndexLeaf) {
        return Err(corrupt("an index page has the wrong level"));
    }
    // An empty key takes no place, so its position only has to exist.
    let is_inside = |at: usize, len: usize| (len == 0 || at >= free_end) && at + len <= buf.len();
    let entries = buf[INDEX_SLOTS_OFFSET..slots_end].chunks_exact(slot_len);
    let len_at = |slot: &[u8], at: usize| usize::from(u16::from_le_bytes([slot[at], slot[at + 1]]));
    if field(60) > HIGH_KEY_PRESENT as usize
        || !is_inside(field(56), field(58))
        || !entries.fold(true, |all, slot| {
            all & is_inside(len_at(slot, 0), len_at(slot, 2))
        })
    {
        return Err(corrupt("an index key is outside of its page"));
    }
    Ok(())
}

// ============================================================================
// IndexLeafRef / IndexLeafMut
// ============================================================================

pub struct IndexLeafRef<'a> {
    buf: &'a [u8],
}

impl<'a> IndexLeafRef<'a> {
    pub fn new(buf: &'a [u8]) -> Result<Self> {
        let hdr = PageHeader::read_from(buf, None)?;
        if hdr.page_type != PageType::IndexLeaf {
            return Err(Error::CorruptPage {
                page_id: hdr.page_id,
                reason: format!("expected IndexLeaf, got {:?}", hdr.page_type),
            });
        }
        Ok(Self { buf })
    }

    #[inline]
    pub fn page_id(&self) -> PageId {
        PageHeader::read_page_id(self.buf)
    }

    #[inline]
    pub fn table_id(&self) -> TableId {
        TableId(u32::from_le_bytes(self.buf[12..16].try_into().unwrap()))
    }

    #[inline]
    pub fn index_id(&self) -> IndexId {
        IndexId(u32::from_le_bytes(self.buf[32..36].try_into().unwrap()))
    }

    #[inline]
    pub fn lsn(&self) -> Lsn {
        PageHeader::read_lsn(self.buf)
    }

    #[inline]
    pub fn entry_count(&self) -> usize {
        u16::from_le_bytes(self.buf[36..38].try_into().unwrap()) as usize
    }

    #[inline]
    pub fn prev_leaf(&self) -> PageId {
        PageId(u32::from_le_bytes(self.buf[40..44].try_into().unwrap()))
    }

    #[inline]
    pub fn next_leaf(&self) -> PageId {
        PageId(u32::from_le_bytes(self.buf[44..48].try_into().unwrap()))
    }

    #[inline]
    pub fn free_start(&self) -> usize {
        INDEX_SLOTS_OFFSET + self.entry_count() * std::mem::size_of::<IndexLeafSlot>()
    }

    #[inline]
    pub fn free_end(&self) -> usize {
        u32::from_le_bytes(self.buf[48..52].try_into().unwrap()) as usize
    }

    #[inline]
    pub fn free_bytes(&self) -> usize {
        self.free_end().saturating_sub(self.free_start())
    }

    #[inline]
    pub fn dead_bytes(&self) -> usize {
        u32::from_le_bytes(self.buf[52..56].try_into().unwrap()) as usize
    }

    #[inline]
    pub fn high_key(&self) -> Option<&'a [u8]> {
        read_high_key(self.buf)
    }

    #[inline]
    pub fn slots(&self) -> &'a [IndexLeafSlot] {
        aligned_slice(self.buf, INDEX_SLOTS_OFFSET, self.entry_count())
    }

    #[inline]
    pub fn key_at(&self, index: usize) -> &'a [u8] {
        let slot = self.slots()[index];
        let off = slot.offset as usize;
        let len = slot.len as usize;
        &self.buf[off..off + len]
    }

    /// How much of [`Self::free_bytes`] an entry takes.
    #[inline]
    pub(crate) fn entry_bytes(key: &[u8]) -> usize {
        std::mem::size_of::<IndexLeafSlot>() + key.len()
    }

    /// Binary search for `target` in this leaf.
    pub fn search(&self, target: &[u8]) -> std::result::Result<usize, usize> {
        let count = self.entry_count();
        let mut lo = 0usize;
        let mut hi = count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.key_at(mid).cmp(target) {
                Ordering::Less => lo = mid + 1,
                Ordering::Greater => hi = mid,
                Ordering::Equal => return Ok(mid),
            }
        }
        Err(lo)
    }

    /// Index of the first entry `>= target`.
    pub fn lower_bound(&self, target: &[u8]) -> usize {
        match self.search(target) {
            Ok(i) | Err(i) => i,
        }
    }

    /// Rebuild a compacted copy of this leaf page with `dead_bytes == 0`.
    pub fn build_compacted(&self, lsn: Lsn) -> Result<PageBuf> {
        let mut out = PageBuf::new(self.buf.len());
        out.with_mut(|b| -> Result<()> {
            let mut leaf = IndexLeafMut::init(
                b,
                self.page_id(),
                self.table_id(),
                self.index_id(),
                self.prev_leaf(),
                self.next_leaf(),
                self.high_key(),
                lsn,
            )?;
            for i in 0..self.entry_count() {
                leaf.insert_key(self.key_at(i))?;
            }
            stamp_page_checksum(b);
            Ok(())
        })?;
        Ok(out)
    }

    /// Split this full leaf while inserting `new_key`.
    /// Returns `(promoted_key, left_buf, right_buf)`.
    pub fn split_with_insert(
        &self,
        right_page_id: PageId,
        new_key: &[u8],
        lsn: Lsn,
    ) -> Result<(Vec<u8>, PageBuf, PageBuf)> {
        let page_size = self.buf.len();
        let slot_sz = std::mem::size_of::<IndexLeafSlot>();
        let mut all: Vec<&[u8]> = (0..self.entry_count()).map(|i| self.key_at(i)).collect();
        let insert_pos = match all.binary_search(&new_key) {
            Ok(pos) => pos,
            Err(pos) => {
                all.insert(pos, new_key);
                pos
            }
        };
        if all.len() < 2 {
            return Err(Error::PageFull {
                page_id: self.page_id(),
            });
        }

        let old_high_key = self.high_key();
        let old_hk_len = old_high_key.map_or(0, |h| h.len());
        let prefix_bytes: Vec<usize> = {
            let mut v = Vec::with_capacity(all.len() + 1);
            v.push(0);
            let mut acc = 0usize;
            for k in &all {
                acc += k.len() + slot_sz;
                v.push(acc);
            }
            v
        };
        let total_entry_bytes = prefix_bytes[all.len()];

        let fits_split = |mid: usize| -> bool {
            let left_bytes = INDEX_SLOTS_OFFSET + prefix_bytes[mid] + all[mid].len();
            let right_bytes =
                INDEX_SLOTS_OFFSET + (total_entry_bytes - prefix_bytes[mid]) + old_hk_len;
            left_bytes <= page_size && right_bytes <= page_size
        };

        // Right-biased 80/20 split for sequential right-edge appends; balanced 50/50 otherwise.
        let right_edge = insert_pos == all.len() - 1 && all.len() >= 4;
        let target_left_bytes = if right_edge {
            (total_entry_bytes * 4) / 5
        } else {
            total_entry_bytes / 2
        };

        let mut best_mid: Option<usize> = None;
        let mut best_diff = usize::MAX;
        for (mid, &left_b) in prefix_bytes.iter().enumerate().take(all.len()).skip(1) {
            if !fits_split(mid) {
                continue;
            }
            let diff = left_b.abs_diff(target_left_bytes);
            if diff < best_diff {
                best_diff = diff;
                best_mid = Some(mid);
            }
        }
        let mid = best_mid.ok_or(Error::PageFull {
            page_id: self.page_id(),
        })?;

        let promoted = all[mid].to_vec();

        let mut left_buf = PageBuf::new(page_size);
        left_buf.with_mut(|b| -> Result<()> {
            let mut left = IndexLeafMut::init(
                b,
                self.page_id(),
                self.table_id(),
                self.index_id(),
                self.prev_leaf(),
                right_page_id,
                Some(&promoted),
                lsn,
            )?;
            for k in &all[..mid] {
                left.insert_key(k)?;
            }
            stamp_page_checksum(b);
            Ok(())
        })?;

        let mut right_buf = PageBuf::new(page_size);
        right_buf.with_mut(|b| -> Result<()> {
            let mut right = IndexLeafMut::init(
                b,
                right_page_id,
                self.table_id(),
                self.index_id(),
                self.page_id(),
                self.next_leaf(),
                old_high_key,
                lsn,
            )?;
            for k in &all[mid..] {
                right.insert_key(k)?;
            }
            stamp_page_checksum(b);
            Ok(())
        })?;

        Ok((promoted, left_buf, right_buf))
    }
}

pub struct IndexLeafMut<'a> {
    buf: &'a mut [u8],
}

impl<'a> IndexLeafMut<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn init(
        buf: &'a mut [u8],
        page_id: PageId,
        table_id: TableId,
        index_id: IndexId,
        prev_leaf: PageId,
        next_leaf: PageId,
        high_key: Option<&[u8]>,
        lsn: Lsn,
    ) -> Result<Self> {
        write_index_header(
            buf,
            PageType::IndexLeaf,
            page_id,
            table_id,
            index_id,
            0,
            prev_leaf,
            next_leaf,
            high_key,
            lsn,
        )?;
        Ok(Self { buf })
    }

    pub fn open(buf: &'a mut [u8]) -> Result<Self> {
        let hdr = PageHeader::read_from(buf, None)?;
        if hdr.page_type != PageType::IndexLeaf {
            return Err(Error::CorruptPage {
                page_id: hdr.page_id,
                reason: format!("expected IndexLeaf, got {:?}", hdr.page_type),
            });
        }
        Ok(Self { buf })
    }

    #[inline]
    pub fn as_ref(&self) -> IndexLeafRef<'_> {
        IndexLeafRef { buf: self.buf }
    }

    #[inline]
    pub fn set_lsn(&mut self, lsn: Lsn) {
        PageHeader::write_lsn(self.buf, lsn);
    }

    #[inline]
    pub fn set_prev_leaf(&mut self, prev: PageId) {
        self.buf[40..44].copy_from_slice(&prev.0.to_le_bytes());
    }

    #[inline]
    pub fn set_next_leaf(&mut self, next: PageId) {
        self.buf[44..48].copy_from_slice(&next.0.to_le_bytes());
    }

    fn set_entry_count(&mut self, count: usize) {
        self.buf[36..38].copy_from_slice(&(count as u16).to_le_bytes());
    }

    fn set_free_end(&mut self, free_end: usize) {
        self.buf[48..52].copy_from_slice(&(free_end as u32).to_le_bytes());
    }

    fn set_dead_bytes(&mut self, dead: usize) {
        self.buf[52..56].copy_from_slice(&(dead as u32).to_le_bytes());
    }

    /// Insert `key` in sorted order. Returns `Ok(true)` if newly inserted, `Ok(false)` if already present.
    pub fn insert_key(&mut self, key: &[u8]) -> Result<bool> {
        let pos = match self.as_ref().search(key) {
            Ok(_) => return Ok(false),
            Err(p) => p,
        };
        let count = self.as_ref().entry_count();
        let slot_sz = std::mem::size_of::<IndexLeafSlot>();
        let needed = slot_sz + key.len();
        if self.as_ref().free_bytes() < needed {
            return Err(Error::PageFull {
                page_id: self.as_ref().page_id(),
            });
        }

        let new_free_end = self.as_ref().free_end() - key.len();
        let off = if key.is_empty() {
            0u16
        } else {
            self.buf[new_free_end..new_free_end + key.len()].copy_from_slice(key);
            new_free_end as u16
        };
        self.set_free_end(new_free_end);

        let slots = aligned_slice_mut::<IndexLeafSlot>(self.buf, INDEX_SLOTS_OFFSET, count + 1);
        if pos < count {
            slots.copy_within(pos..count, pos + 1);
        }
        slots[pos] = IndexLeafSlot {
            offset: off,
            len: key.len() as u16,
        };
        self.set_entry_count(count + 1);
        Ok(true)
    }

    /// Delete `key` if present. Returns `Ok(true)` if deleted, `Ok(false)` if absent.
    pub fn delete_key(&mut self, key: &[u8]) -> Result<bool> {
        let pos = match self.as_ref().search(key) {
            Ok(p) => p,
            Err(_) => return Ok(false),
        };
        let count = self.as_ref().entry_count();
        let dead = self.as_ref().dead_bytes() + self.as_ref().slots()[pos].len as usize;
        let slots = aligned_slice_mut::<IndexLeafSlot>(self.buf, INDEX_SLOTS_OFFSET, count);
        if pos + 1 < count {
            slots.copy_within(pos + 1..count, pos);
        }
        slots[count - 1] = IndexLeafSlot::default();
        self.set_entry_count(count - 1);
        self.set_dead_bytes(dead);
        Ok(true)
    }
}

// ============================================================================
// IndexInternalRef / IndexInternalMut
// ============================================================================

pub struct IndexInternalRef<'a> {
    buf: &'a [u8],
}

impl<'a> IndexInternalRef<'a> {
    pub fn new(buf: &'a [u8]) -> Result<Self> {
        let hdr = PageHeader::read_from(buf, None)?;
        if hdr.page_type != PageType::IndexInternal {
            return Err(Error::CorruptPage {
                page_id: hdr.page_id,
                reason: format!("expected IndexInternal, got {:?}", hdr.page_type),
            });
        }
        Ok(Self { buf })
    }

    #[inline]
    pub fn page_id(&self) -> PageId {
        PageHeader::read_page_id(self.buf)
    }

    #[inline]
    pub fn table_id(&self) -> TableId {
        TableId(u32::from_le_bytes(self.buf[12..16].try_into().unwrap()))
    }

    #[inline]
    pub fn index_id(&self) -> IndexId {
        IndexId(u32::from_le_bytes(self.buf[32..36].try_into().unwrap()))
    }

    #[inline]
    pub fn lsn(&self) -> Lsn {
        PageHeader::read_lsn(self.buf)
    }

    #[inline]
    pub fn entry_count(&self) -> usize {
        u16::from_le_bytes(self.buf[36..38].try_into().unwrap()) as usize
    }

    #[inline]
    pub fn level(&self) -> u16 {
        u16::from_le_bytes(self.buf[38..40].try_into().unwrap())
    }

    #[inline]
    pub fn leftmost_child(&self) -> PageId {
        PageId(u32::from_le_bytes(self.buf[40..44].try_into().unwrap()))
    }

    #[inline]
    pub fn free_start(&self) -> usize {
        INDEX_SLOTS_OFFSET + self.entry_count() * std::mem::size_of::<IndexInternalSlot>()
    }

    #[inline]
    pub fn free_end(&self) -> usize {
        u32::from_le_bytes(self.buf[48..52].try_into().unwrap()) as usize
    }

    #[inline]
    pub fn free_bytes(&self) -> usize {
        self.free_end().saturating_sub(self.free_start())
    }

    #[inline]
    pub fn high_key(&self) -> Option<&'a [u8]> {
        read_high_key(self.buf)
    }

    #[inline]
    pub fn slots(&self) -> &'a [IndexInternalSlot] {
        aligned_slice(self.buf, INDEX_SLOTS_OFFSET, self.entry_count())
    }

    #[inline]
    pub fn key_at(&self, index: usize) -> &'a [u8] {
        let slot = self.slots()[index];
        let off = slot.offset as usize;
        let len = slot.len as usize;
        &self.buf[off..off + len]
    }

    #[inline]
    pub fn child_at(&self, index: usize) -> PageId {
        PageId(self.slots()[index].child)
    }

    /// Binary search for the child page responsible for `target`.
    pub fn find_child(&self, target: &[u8]) -> PageId {
        self.nth_child(self.child_index(target))
    }

    /// Position of the child responsible for `target` among the `entry_count() + 1` children.
    pub fn child_index(&self, target: &[u8]) -> usize {
        let mut lo = 0usize;
        let mut hi = self.entry_count();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.key_at(mid) <= target {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        lo
    }

    /// Position of the child with the last keys below `target`.
    pub fn child_below(&self, target: &[u8]) -> usize {
        let (mut low, mut high) = (0, self.entry_count());
        while low < high {
            let middle = low + (high - low) / 2;
            if self.key_at(middle) < target {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        low
    }

    /// Child at `position`, where 0 is the leftmost child.
    #[inline]
    pub fn nth_child(&self, position: usize) -> PageId {
        match position.checked_sub(1) {
            None => self.leftmost_child(),
            Some(slot) => self.child_at(slot),
        }
    }

    /// This page without some of its children. The one after them takes over their keys, so it has
    /// to exist.
    pub(crate) fn without_children(&self, gone: std::ops::Range<usize>) -> Result<PageBuf> {
        debug_assert!(gone.end <= self.entry_count());
        let heir = self.nth_child(gone.end);
        let leftmost = if gone.start == 0 {
            heir
        } else {
            self.leftmost_child()
        };
        let mut out = PageBuf::new(self.buf.len());
        out.with_mut(|b| -> Result<()> {
            let mut page = IndexInternalMut::init(
                b,
                self.page_id(),
                self.table_id(),
                self.index_id(),
                self.level(),
                leftmost,
                self.high_key(),
                Lsn::ZERO,
            )?;
            // The key in slot `i` stands before child `i + 1`.
            for slot in (0..gone.start).chain(gone.end..self.entry_count()) {
                let child = if slot + 1 == gone.start {
                    heir
                } else {
                    self.child_at(slot)
                };
                page.insert_separator(self.key_at(slot), child)?;
            }
            Ok(())
        })?;
        Ok(out)
    }

    #[inline]
    pub fn can_insert(&self, sep_key_len: usize) -> bool {
        self.free_bytes() >= std::mem::size_of::<IndexInternalSlot>() + sep_key_len
    }

    /// Split this full internal node while inserting `(new_key, new_child)`.
    /// Returns `(promoted_key, left_buf, right_buf)`.
    pub fn split_with_insert(
        &self,
        right_page_id: PageId,
        new_key: &[u8],
        new_child: PageId,
        lsn: Lsn,
    ) -> Result<(Vec<u8>, PageBuf, PageBuf)> {
        let page_size = self.buf.len();
        let slot_sz = std::mem::size_of::<IndexInternalSlot>();
        let mut all: Vec<(&[u8], PageId)> = (0..self.entry_count())
            .map(|i| (self.key_at(i), self.child_at(i)))
            .collect();
        let pos = all.partition_point(|(k, _)| *k < new_key);
        all.insert(pos, (new_key, new_child));

        if all.len() < 3 {
            return Err(Error::PageFull {
                page_id: self.page_id(),
            });
        }

        let old_high_key = self.high_key();
        let old_hk_len = old_high_key.map_or(0, |h| h.len());
        let prefix_bytes: Vec<usize> = {
            let mut v = Vec::with_capacity(all.len() + 1);
            v.push(0);
            let mut acc = 0usize;
            for (k, _) in &all {
                acc += k.len() + slot_sz;
                v.push(acc);
            }
            v
        };
        let total_bytes = prefix_bytes[all.len()];
        let target_left = total_bytes / 2;

        let mut best_mid: Option<usize> = None;
        let mut best_diff = usize::MAX;
        // Require mid in 1..all.len() - 1 so both left and right keep >= 1 separator (>= 2 children).
        for mid in 1..all.len() - 1 {
            let left_bytes = INDEX_SLOTS_OFFSET + prefix_bytes[mid] + all[mid].0.len();
            let right_bytes =
                INDEX_SLOTS_OFFSET + (total_bytes - prefix_bytes[mid + 1]) + old_hk_len;
            if left_bytes <= page_size && right_bytes <= page_size {
                let diff = prefix_bytes[mid].abs_diff(target_left);
                if diff < best_diff {
                    best_diff = diff;
                    best_mid = Some(mid);
                }
            }
        }
        let mid = best_mid.ok_or(Error::PageFull {
            page_id: self.page_id(),
        })?;

        let promoted = all[mid].0.to_vec();
        let right_leftmost = all[mid].1;

        let mut left_buf = PageBuf::new(page_size);
        left_buf.with_mut(|b| -> Result<()> {
            let mut left = IndexInternalMut::init(
                b,
                self.page_id(),
                self.table_id(),
                self.index_id(),
                self.level(),
                self.leftmost_child(),
                Some(&promoted),
                lsn,
            )?;
            for &(k, c) in &all[..mid] {
                left.insert_separator(k, c)?;
            }
            stamp_page_checksum(b);
            Ok(())
        })?;

        let mut right_buf = PageBuf::new(page_size);
        right_buf.with_mut(|b| -> Result<()> {
            let mut right = IndexInternalMut::init(
                b,
                right_page_id,
                self.table_id(),
                self.index_id(),
                self.level(),
                right_leftmost,
                old_high_key,
                lsn,
            )?;
            for &(k, c) in &all[mid + 1..] {
                right.insert_separator(k, c)?;
            }
            stamp_page_checksum(b);
            Ok(())
        })?;

        Ok((promoted, left_buf, right_buf))
    }
}

pub struct IndexInternalMut<'a> {
    buf: &'a mut [u8],
}

impl<'a> IndexInternalMut<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn init(
        buf: &'a mut [u8],
        page_id: PageId,
        table_id: TableId,
        index_id: IndexId,
        level: u16,
        leftmost_child: PageId,
        high_key: Option<&[u8]>,
        lsn: Lsn,
    ) -> Result<Self> {
        write_index_header(
            buf,
            PageType::IndexInternal,
            page_id,
            table_id,
            index_id,
            level,
            leftmost_child,
            PageId::NONE,
            high_key,
            lsn,
        )?;
        Ok(Self { buf })
    }

    pub fn open(buf: &'a mut [u8]) -> Result<Self> {
        let hdr = PageHeader::read_from(buf, None)?;
        if hdr.page_type != PageType::IndexInternal {
            return Err(Error::CorruptPage {
                page_id: hdr.page_id,
                reason: format!("expected IndexInternal, got {:?}", hdr.page_type),
            });
        }
        Ok(Self { buf })
    }

    #[inline]
    pub fn as_ref(&self) -> IndexInternalRef<'_> {
        IndexInternalRef { buf: self.buf }
    }

    #[inline]
    pub fn set_lsn(&mut self, lsn: Lsn) {
        PageHeader::write_lsn(self.buf, lsn);
    }

    fn set_entry_count(&mut self, count: usize) {
        self.buf[36..38].copy_from_slice(&(count as u16).to_le_bytes());
    }

    fn set_free_end(&mut self, free_end: usize) {
        self.buf[48..52].copy_from_slice(&(free_end as u32).to_le_bytes());
    }

    /// Insert a sorted `(separator_key, right_child)` entry. Returns `Err(PageFull)` if full.
    pub fn insert_separator(&mut self, key: &[u8], right_child: PageId) -> Result<()> {
        let count = self.as_ref().entry_count();
        let slot_sz = std::mem::size_of::<IndexInternalSlot>();
        if self.as_ref().free_bytes() < slot_sz + key.len() {
            return Err(Error::PageFull {
                page_id: self.as_ref().page_id(),
            });
        }

        let pos = {
            let r = self.as_ref();
            let mut lo = 0usize;
            let mut hi = count;
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                if r.key_at(mid) < key {
                    lo = mid + 1;
                } else {
                    hi = mid;
                }
            }
            lo
        };

        let new_free_end = self.as_ref().free_end() - key.len();
        let off = if key.is_empty() {
            0u16
        } else {
            self.buf[new_free_end..new_free_end + key.len()].copy_from_slice(key);
            new_free_end as u16
        };
        self.set_free_end(new_free_end);

        let slots = aligned_slice_mut::<IndexInternalSlot>(self.buf, INDEX_SLOTS_OFFSET, count + 1);
        if pos < count {
            slots.copy_within(pos..count, pos + 1);
        }
        slots[pos] = IndexInternalSlot {
            offset: off,
            len: key.len() as u16,
            child: right_child.0,
        };
        self.set_entry_count(count + 1);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::key::max_index_key_len;

    #[test]
    fn leaf_insert_delete_compact_and_max_key_split_across_page_sizes() {
        for page_size in [8192usize, 16384, 32768, 65536] {
            let max_k = max_index_key_len(page_size);
            let mut buf = PageBuf::new(page_size);
            let hk = vec![0xFFu8; max_k];
            buf.with_mut(|b| {
                IndexLeafMut::init(
                    b,
                    PageId(2),
                    TableId(1),
                    IndexId(1),
                    PageId::NONE,
                    PageId::NONE,
                    Some(&hk),
                    Lsn(1),
                )
                .unwrap();
            });

            // 3 max-sized keys + max-sized high_key must always fit!
            for i in 0u8..3 {
                let mut k = vec![i; max_k];
                k[0] = i + 1;
                let inserted = buf
                    .with_mut(|b| IndexLeafMut::open(b).unwrap().insert_key(&k))
                    .unwrap();
                assert!(inserted);
            }
            // Idempotent duplicate insert
            let mut dup = vec![0u8; max_k];
            dup[0] = 1;
            assert!(
                !buf.with_mut(|b| IndexLeafMut::open(b).unwrap().insert_key(&dup))
                    .unwrap()
            );

            // 4th max-sized key overflows -> splits cleanly into 2 non-empty leaves
            let k4 = vec![4u8; max_k];
            assert!(matches!(
                buf.with_mut(|b| IndexLeafMut::open(b).unwrap().insert_key(&k4)),
                Err(Error::PageFull { .. })
            ));
            let (promoted, left, right) = IndexLeafRef::new(&buf)
                .unwrap()
                .split_with_insert(PageId(3), &k4, Lsn(2))
                .unwrap();
            let left_entries_before = {
                let lref = IndexLeafRef::new(&left).unwrap();
                let rref = IndexLeafRef::new(&right).unwrap();
                assert_eq!(lref.entry_count() + rref.entry_count(), 4);
                // Right-edge append triggers 80/20 split (3 on left, 1 on right)
                assert_eq!(lref.entry_count(), 3);
                assert_eq!(rref.entry_count(), 1);
                assert_eq!(lref.high_key(), Some(promoted.as_slice()));
                assert_eq!(rref.high_key(), Some(hk.as_slice()));
                assert_eq!(lref.next_leaf(), PageId(3));
                assert_eq!(rref.prev_leaf(), PageId(2));
                lref.entry_count()
            };

            // Interior insert triggers balanced 50/50 split (2 on left, 2 on right)
            let k_mid = vec![2u8; max_k];
            let (_, mid_l, mid_r) = IndexLeafRef::new(&buf)
                .unwrap()
                .split_with_insert(PageId(4), &k_mid, Lsn(2))
                .unwrap();
            assert_eq!(IndexLeafRef::new(&mid_l).unwrap().entry_count(), 2);
            assert_eq!(IndexLeafRef::new(&mid_r).unwrap().entry_count(), 2);

            // Delete & compact
            let mut left_mut = left;
            assert!(
                left_mut
                    .with_mut(|b| IndexLeafMut::open(b).unwrap().delete_key(&dup))
                    .unwrap()
            );
            assert_eq!(IndexLeafRef::new(&left_mut).unwrap().dead_bytes(), max_k);
            let compacted = IndexLeafRef::new(&left_mut)
                .unwrap()
                .build_compacted(Lsn(3))
                .unwrap();
            assert_eq!(IndexLeafRef::new(&compacted).unwrap().dead_bytes(), 0);
            assert_eq!(
                IndexLeafRef::new(&compacted).unwrap().entry_count(),
                left_entries_before - 1
            );
        }
    }

    #[test]
    fn internal_max_key_split_guarantees_non_degenerate_children() {
        for page_size in [8192usize, 16384, 32768, 65536] {
            let max_k = max_index_key_len(page_size);
            let hk = vec![0xFFu8; max_k];
            let mut buf = PageBuf::new(page_size);
            buf.with_mut(|b| {
                IndexInternalMut::init(
                    b,
                    PageId(10),
                    TableId(1),
                    IndexId(1),
                    1,
                    PageId(2),
                    Some(&hk),
                    Lsn(1),
                )
                .unwrap();
            });

            // 3 max-sized separators + max-sized high_key always fit
            for i in 0u8..3 {
                let k = vec![i + 1; max_k];
                buf.with_mut(|b| {
                    IndexInternalMut::open(b)
                        .unwrap()
                        .insert_separator(&k, PageId(3 + i as u32))
                })
                .unwrap();
            }

            let k4 = vec![4u8; max_k];
            assert!(!IndexInternalRef::new(&buf).unwrap().can_insert(k4.len()));
            let (promoted, left, right) = IndexInternalRef::new(&buf)
                .unwrap()
                .split_with_insert(PageId(11), &k4, PageId(6), Lsn(2))
                .unwrap();
            let lref = IndexInternalRef::new(&left).unwrap();
            let rref = IndexInternalRef::new(&right).unwrap();
            assert!(lref.entry_count() >= 1 && rref.entry_count() >= 1);
            assert_eq!(lref.entry_count() + rref.entry_count() + 1, 4);
            assert_eq!(lref.high_key(), Some(promoted.as_slice()));
            assert_eq!(rref.high_key(), Some(hk.as_slice()));
            assert_eq!(lref.find_child(&vec![0u8; max_k]), PageId(2));
        }
    }
}
