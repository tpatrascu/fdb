//! B+ tree internal node page storing sorted `(RowId, right_child: PageId)` separator entries.

use crate::error::{Error, Result};
use crate::page::{
    PageBuf, PageHeader, PageType, Pod, aligned_slice, aligned_slice_mut, stamp_page_checksum,
};
use crate::types::{Lsn, PageId, RowId, TableId};

pub const INTERNAL_HEADER_OFFSET: usize = 32;
pub const INTERNAL_ENTRIES_OFFSET: usize = 56; // 8-byte aligned

#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct InternalEntry {
    pub key: u64,
    pub child: u32,
    pub pad: u32,
}

// SAFETY: InternalEntry is #[repr(C)] with u64 + u32 + u32 = 16 bytes, no padding.
unsafe impl Pod for InternalEntry {}

#[inline]
pub const fn internal_max_keys(page_size: usize) -> usize {
    (page_size - INTERNAL_ENTRIES_OFFSET) / std::mem::size_of::<InternalEntry>()
}

pub struct BTreeInternalRef<'a> {
    buf: &'a [u8],
}

impl<'a> BTreeInternalRef<'a> {
    pub fn new(buf: &'a [u8]) -> Result<Self> {
        let hdr = PageHeader::read_from(buf, None)?;
        if hdr.page_type != PageType::BTreeInternal {
            return Err(Error::CorruptPage {
                page_id: hdr.page_id,
                reason: format!("expected BTreeInternal, got {:?}", hdr.page_type),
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
    pub fn lsn(&self) -> Lsn {
        PageHeader::read_lsn(self.buf)
    }

    #[inline]
    pub fn key_count(&self) -> usize {
        u16::from_le_bytes(self.buf[32..34].try_into().unwrap()) as usize
    }

    #[inline]
    pub fn level(&self) -> u16 {
        u16::from_le_bytes(self.buf[34..36].try_into().unwrap())
    }

    #[inline]
    pub fn leftmost_child(&self) -> PageId {
        PageId(u32::from_le_bytes(self.buf[36..40].try_into().unwrap()))
    }

    #[inline]
    pub fn min_key(&self) -> RowId {
        RowId(u64::from_le_bytes(self.buf[40..48].try_into().unwrap()))
    }

    #[inline]
    pub fn max_key(&self) -> RowId {
        RowId(u64::from_le_bytes(self.buf[48..56].try_into().unwrap()))
    }

    #[inline]
    pub fn entries(&self) -> &[InternalEntry] {
        aligned_slice(self.buf, INTERNAL_ENTRIES_OFFSET, self.key_count())
    }

    /// Binary search for the child page responsible for `row_id`.
    pub fn find_child(&self, row_id: RowId) -> PageId {
        let entries = self.entries();
        let idx = entries.partition_point(|e| e.key <= row_id.0);
        if idx == 0 {
            self.leftmost_child()
        } else {
            PageId(entries[idx - 1].child)
        }
    }

    pub fn is_full(&self) -> bool {
        self.key_count() >= internal_max_keys(self.buf.len())
    }

    /// Split this full internal node while inserting `(new_key, new_child)`.
    /// Returns `(promoted_key, left_page_buf, right_page_buf)`.
    pub fn split_with_insert(
        &self,
        right_page_id: PageId,
        new_key: RowId,
        new_child: PageId,
        lsn: Lsn,
    ) -> Result<(RowId, PageBuf, PageBuf)> {
        let r = self;
        let page_size = self.buf.len();
        let mut all: Vec<InternalEntry> = r.entries().to_vec();
        let pos = all.partition_point(|e| e.key < new_key.0);
        all.insert(
            pos,
            InternalEntry {
                key: new_key.0,
                child: new_child.0,
                pad: 0,
            },
        );

        let mid = all.len() / 2;
        let promoted = all[mid];
        let promoted_key = RowId(promoted.key);
        let right_leftmost = PageId(promoted.child);

        let mut left_buf = PageBuf::new(page_size);
        left_buf.with_mut(|b| -> Result<()> {
            let mut left = BTreeInternalMut::init(
                b,
                r.page_id(),
                r.table_id(),
                r.level(),
                r.leftmost_child(),
                r.min_key(),
                promoted_key,
                lsn,
            );
            for e in &all[..mid] {
                left.insert_separator(RowId(e.key), PageId(e.child))?;
            }
            stamp_page_checksum(b);
            Ok(())
        })?;

        let mut right_buf = PageBuf::new(page_size);
        right_buf.with_mut(|b| -> Result<()> {
            let mut right = BTreeInternalMut::init(
                b,
                right_page_id,
                r.table_id(),
                r.level(),
                right_leftmost,
                promoted_key,
                r.max_key(),
                lsn,
            );
            for e in &all[mid + 1..] {
                right.insert_separator(RowId(e.key), PageId(e.child))?;
            }
            stamp_page_checksum(b);
            Ok(())
        })?;

        Ok((promoted_key, left_buf, right_buf))
    }
}

pub struct BTreeInternalMut<'a> {
    buf: &'a mut [u8],
}

impl<'a> BTreeInternalMut<'a> {
    #[allow(clippy::too_many_arguments)]
    pub fn init(
        buf: &'a mut [u8],
        page_id: PageId,
        table_id: TableId,
        level: u16,
        leftmost_child: PageId,
        min_key: RowId,
        max_key: RowId,
        lsn: Lsn,
    ) -> Self {
        buf.fill(0);
        PageHeader {
            page_type: PageType::BTreeInternal,
            flags: 0,
            checksum: 0,
            page_id,
            table_id,
            lsn,
            schema_version: 0,
        }
        .write_to(buf);
        buf[32..34].copy_from_slice(&0u16.to_le_bytes());
        buf[34..36].copy_from_slice(&level.to_le_bytes());
        buf[36..40].copy_from_slice(&leftmost_child.0.to_le_bytes());
        buf[40..48].copy_from_slice(&min_key.0.to_le_bytes());
        buf[48..56].copy_from_slice(&max_key.0.to_le_bytes());
        Self { buf }
    }

    pub fn open(buf: &'a mut [u8]) -> Result<Self> {
        let hdr = PageHeader::read_from(buf, None)?;
        if hdr.page_type != PageType::BTreeInternal {
            return Err(Error::CorruptPage {
                page_id: hdr.page_id,
                reason: format!("expected BTreeInternal, got {:?}", hdr.page_type),
            });
        }
        Ok(Self { buf })
    }

    pub fn as_ref(&self) -> BTreeInternalRef<'_> {
        BTreeInternalRef { buf: self.buf }
    }

    pub fn set_lsn(&mut self, lsn: Lsn) {
        PageHeader::write_lsn(self.buf, lsn);
    }

    fn set_key_count(&mut self, count: usize) {
        self.buf[32..34].copy_from_slice(&(count as u16).to_le_bytes());
    }

    pub fn set_max_key(&mut self, key: RowId) {
        self.buf[48..56].copy_from_slice(&key.0.to_le_bytes());
    }

    /// Remove `count` entries from `first` on, each a separator with the child to its right. The
    /// child before them is then responsible for their keys.
    pub fn remove_entries(&mut self, first: usize, count: usize) {
        let old = self.as_ref().key_count();
        let entries = aligned_slice_mut::<InternalEntry>(self.buf, INTERNAL_ENTRIES_OFFSET, old);
        entries.copy_within(first + count.., first);
        self.set_key_count(old - count);
    }

    /// Insert a sorted `(separator_key, right_child)` entry. Returns `Err(PageFull)` if full.
    pub fn insert_separator(&mut self, key: RowId, right_child: PageId) -> Result<()> {
        let count = self.as_ref().key_count();
        let max_keys = internal_max_keys(self.buf.len());
        if count >= max_keys {
            return Err(Error::PageFull {
                page_id: self.as_ref().page_id(),
            });
        }
        let entries =
            aligned_slice_mut::<InternalEntry>(self.buf, INTERNAL_ENTRIES_OFFSET, count + 1);
        let pos = entries[..count].partition_point(|e| e.key < key.0);
        if pos < count {
            entries.copy_within(pos..count, pos + 1);
        }
        entries[pos] = InternalEntry {
            key: key.0,
            child: right_child.0,
            pad: 0,
        };
        self.set_key_count(count + 1);
        Ok(())
    }

    /// Split this full internal node while inserting `(new_key, new_child)`.
    /// Returns `(promoted_key, left_page_buf, right_page_buf)`.
    pub fn split_with_insert(
        &self,
        right_page_id: PageId,
        new_key: RowId,
        new_child: PageId,
        lsn: Lsn,
    ) -> Result<(RowId, PageBuf, PageBuf)> {
        let r = self.as_ref();
        let page_size = self.buf.len();
        let mut all: Vec<InternalEntry> = r.entries().to_vec();
        let pos = all.partition_point(|e| e.key < new_key.0);
        all.insert(
            pos,
            InternalEntry {
                key: new_key.0,
                child: new_child.0,
                pad: 0,
            },
        );

        let mid = all.len() / 2;
        let promoted = all[mid];
        let promoted_key = RowId(promoted.key);
        let right_leftmost = PageId(promoted.child);

        let mut left_buf = PageBuf::new(page_size);
        left_buf.with_mut(|b| -> Result<()> {
            let mut left = BTreeInternalMut::init(
                b,
                r.page_id(),
                r.table_id(),
                r.level(),
                r.leftmost_child(),
                r.min_key(),
                promoted_key,
                lsn,
            );
            for e in &all[..mid] {
                left.insert_separator(RowId(e.key), PageId(e.child))?;
            }
            stamp_page_checksum(b);
            Ok(())
        })?;

        let mut right_buf = PageBuf::new(page_size);
        right_buf.with_mut(|b| -> Result<()> {
            let mut right = BTreeInternalMut::init(
                b,
                right_page_id,
                r.table_id(),
                r.level(),
                right_leftmost,
                promoted_key,
                r.max_key(),
                lsn,
            );
            for e in &all[mid + 1..] {
                right.insert_separator(RowId(e.key), PageId(e.child))?;
            }
            stamp_page_checksum(b);
            Ok(())
        })?;

        Ok((promoted_key, left_buf, right_buf))
    }
}
