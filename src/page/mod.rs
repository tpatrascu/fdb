pub mod btree_internal;
pub mod index_page;
pub(crate) mod list;
pub mod meta;
pub mod pax_leaf;
pub mod varlen;

use std::ops::Deref;

use arrow_buffer::{Buffer, MutableBuffer};

use crate::checksum::crc32c;
use crate::error::{Error, Result};
use crate::types::{Lsn, PageId, TableId};

pub const MIN_PAGE_SIZE: usize = 8192;
pub const DEFAULT_PAGE_SIZE: usize = 32768;
pub const MAX_PAGE_SIZE: usize = 65536;
pub const PAGE_HEADER_SIZE: usize = 32;
pub const PAGE_MAGIC_BYTE: u8 = 0x50; // 'P'

/// Validate that a page size is a power of two within `[MIN_PAGE_SIZE, MAX_PAGE_SIZE]`.
pub fn validate_page_size(page_size: usize) -> Result<()> {
    if !page_size.is_power_of_two() || !(MIN_PAGE_SIZE..=MAX_PAGE_SIZE).contains(&page_size) {
        return Err(Error::InvalidConfig(format!(
            "page_size must be a power of 2 between {MIN_PAGE_SIZE} and {MAX_PAGE_SIZE}, got {page_size}"
        )));
    }
    Ok(())
}

#[inline]
pub const fn align_up(offset: usize, align: usize) -> usize {
    (offset + align - 1) & !(align - 1)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum PageType {
    Meta = 0,
    BTreeInternal = 1,
    PaxLeaf = 2,
    Overflow = 3,
    Catalog = 4,
    Free = 5,
    IndexInternal = 6,
    IndexLeaf = 7,
}

impl PageType {
    pub fn from_u8(v: u8, page_id: PageId) -> Result<Self> {
        match v {
            0 => Ok(PageType::Meta),
            1 => Ok(PageType::BTreeInternal),
            2 => Ok(PageType::PaxLeaf),
            3 => Ok(PageType::Overflow),
            4 => Ok(PageType::Catalog),
            5 => Ok(PageType::Free),
            6 => Ok(PageType::IndexInternal),
            7 => Ok(PageType::IndexLeaf),
            _ => Err(Error::CorruptPage {
                page_id,
                reason: format!("unknown PageType {v}"),
            }),
        }
    }
}

/// 64-byte aligned page buffer backed directly by an Apache Arrow `Buffer`.
///
/// Supports O(1) wait-free refcounted snapshots (`arrow_buffer()`) for zero-copy
/// Arrow `RecordBatch` / `ArrowZSetBatch` scans, and zero-copy in-place mutation
/// via `Buffer::into_mutable()` when uniquely owned (transparently copying on write
/// only if an active scan still holds a snapshot of this page).
#[derive(Clone)]
pub struct PageBuf {
    inner: Buffer,
}

// Restore ownership even when a mutation closure unwinds. The bytes may be partially
// edited, but the page allocation and length must always remain valid.
struct RestorePageBuffer<'a> {
    target: &'a mut Buffer,
    mutable: Option<MutableBuffer>,
}

impl Drop for RestorePageBuffer<'_> {
    fn drop(&mut self) {
        *self.target = Buffer::from(self.mutable.take().unwrap());
    }
}

impl PageBuf {
    /// Allocate a zeroed, 64-byte aligned Arrow-backed page buffer of length `page_size`.
    pub fn new(page_size: usize) -> Self {
        debug_assert!(page_size >= 64 && page_size.is_multiple_of(64));
        let mb = MutableBuffer::from_len_zeroed(page_size);
        Self {
            inner: Buffer::from(mb),
        }
    }

    /// Create an owned 64-byte aligned Arrow-backed page buffer copied from `bytes`.
    pub fn from_bytes(bytes: &[u8]) -> Self {
        let mut mb = MutableBuffer::with_capacity(bytes.len());
        mb.extend_from_slice(bytes);
        Self {
            inner: Buffer::from(mb),
        }
    }

    /// Wrap an existing Arrow `Buffer` as a `PageBuf`.
    pub fn from_arrow_buffer(buf: Buffer) -> Self {
        Self { inner: buf }
    }

    /// O(1) atomic refcount bump returning a shared Apache Arrow `Buffer` snapshot.
    #[inline]
    pub fn arrow_buffer(&self) -> Buffer {
        self.inner.clone()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    #[inline]
    pub fn as_slice(&self) -> &[u8] {
        self.inner.as_slice()
    }

    /// Mutate the page bytes via Copy-on-Write:
    /// - Fast path (uniquely owned): mutates the 64-byte aligned Arrow allocation in-place (0 copies).
    /// - Shared path (concurrent scan holds a snapshot): copies the page once into a fresh `MutableBuffer`.
    pub fn with_mut<R>(&mut self, f: impl FnOnce(&mut [u8]) -> R) -> R {
        self.with_mut_tracked(f).0
    }

    /// Same as `with_mut`, additionally returning `true` iff a Copy-on-Write clone occurred.
    pub fn with_mut_tracked<R>(&mut self, f: impl FnOnce(&mut [u8]) -> R) -> (R, bool) {
        let placeholder = Buffer::from_vec(Vec::<u8>::new());
        let current = std::mem::replace(&mut self.inner, placeholder);
        let (mutable, did_cow) = match current.into_mutable() {
            Ok(m) => (m, false),
            Err(shared) => {
                let mut copy = MutableBuffer::with_capacity(shared.len());
                copy.extend_from_slice(shared.as_slice());
                (copy, true)
            }
        };
        let mut restore = RestorePageBuffer {
            target: &mut self.inner,
            mutable: Some(mutable),
        };
        let result = f(restore.mutable.as_mut().unwrap().as_slice_mut());
        (result, did_cow)
    }

    /// Mutate the page bytes in-place ONLY if uniquely owned (no concurrent Arrow snapshot holds a
    /// refcount). Returns `None` without copying when shared.
    pub fn try_with_mut_inplace<R>(&mut self, f: impl FnOnce(&mut [u8]) -> R) -> Option<R> {
        let placeholder = Buffer::from_vec(Vec::<u8>::new());
        let current = std::mem::replace(&mut self.inner, placeholder);
        match current.into_mutable() {
            Ok(mutable) => {
                let mut restore = RestorePageBuffer {
                    target: &mut self.inner,
                    mutable: Some(mutable),
                };
                Some(f(restore.mutable.as_mut().unwrap().as_slice_mut()))
            }
            Err(shared) => {
                self.inner = shared;
                None
            }
        }
    }

    pub fn zero(&mut self) {
        self.with_mut(|b| b.fill(0));
    }
}

impl Deref for PageBuf {
    type Target = [u8];
    #[inline]
    fn deref(&self) -> &Self::Target {
        self.inner.as_slice()
    }
}

impl std::fmt::Debug for PageBuf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PageBuf").field("len", &self.len()).finish()
    }
}

/// The way from the root of a tree to a leaf. Without this, a damaged page could lead around in
/// circles forever.
#[derive(Default)]
pub(crate) struct Descent {
    above: Option<u16>,
}

impl Descent {
    /// Every internal page on the way has to be below the last one.
    pub(crate) fn enter(&mut self, page_id: PageId, level: u16) -> Result<()> {
        if self.above.is_some_and(|above| level >= above) {
            return Err(Error::CorruptPage {
                page_id,
                reason: "a page is not below its parent".into(),
            });
        }
        self.above = Some(level);
        Ok(())
    }
}

/// Marker trait for plain-old-data types safely viewable from aligned little-endian page bytes.
///
/// # Safety
/// Implementations must have no uninitialized padding bytes and all bit patterns must be valid.
pub unsafe trait Pod: Copy + 'static {}

unsafe impl Pod for u8 {}
unsafe impl Pod for i32 {}
unsafe impl Pod for i64 {}
unsafe impl Pod for u64 {}
unsafe impl Pod for u128 {}
unsafe impl Pod for f32 {}
unsafe impl Pod for f64 {}

/// Zero-copy typed slice view over an aligned region of a page buffer.
#[inline]
pub fn aligned_slice<T: Pod>(buf: &[u8], byte_offset: usize, count: usize) -> &[T] {
    #[cfg(not(target_endian = "little"))]
    compile_error!("fdb requires a little-endian target for zero-copy Arrow PAX slices");

    let byte_len = count
        .checked_mul(std::mem::size_of::<T>())
        .expect("slice byte length overflow");
    let end = byte_offset
        .checked_add(byte_len)
        .expect("slice end overflow");
    assert!(
        end <= buf.len(),
        "aligned_slice out of bounds: {end} > {}",
        buf.len()
    );
    let ptr = unsafe { buf.as_ptr().add(byte_offset) };
    assert!(
        (ptr as usize).is_multiple_of(std::mem::align_of::<T>()),
        "unaligned slice access for {} at offset {byte_offset}",
        std::any::type_name::<T>()
    );
    // SAFETY: bounds, alignment, and Pod invariants verified above.
    unsafe { std::slice::from_raw_parts(ptr as *const T, count) }
}

/// Zero-copy mutable typed slice view over an aligned region of a page buffer.
#[inline]
pub fn aligned_slice_mut<T: Pod>(buf: &mut [u8], byte_offset: usize, count: usize) -> &mut [T] {
    #[cfg(not(target_endian = "little"))]
    compile_error!("fdb requires a little-endian target for zero-copy Arrow PAX slices");

    let byte_len = count
        .checked_mul(std::mem::size_of::<T>())
        .expect("slice byte length overflow");
    let end = byte_offset
        .checked_add(byte_len)
        .expect("slice end overflow");
    assert!(
        end <= buf.len(),
        "aligned_slice_mut out of bounds: {end} > {}",
        buf.len()
    );
    let ptr = unsafe { buf.as_mut_ptr().add(byte_offset) };
    assert!(
        (ptr as usize).is_multiple_of(std::mem::align_of::<T>()),
        "unaligned mutable slice access for {} at offset {byte_offset}",
        std::any::type_name::<T>()
    );
    // SAFETY: bounds, alignment, and Pod invariants verified above.
    unsafe { std::slice::from_raw_parts_mut(ptr as *mut T, count) }
}

/// Common 32-byte header present at offset 0 of every page.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PageHeader {
    pub page_type: PageType,
    pub flags: u16,
    pub checksum: u32,
    pub page_id: PageId,
    pub table_id: TableId,
    pub lsn: Lsn,
    pub schema_version: u32,
}

impl PageHeader {
    pub fn write_to(&self, buf: &mut [u8]) {
        assert!(buf.len() >= PAGE_HEADER_SIZE);
        buf[0] = PAGE_MAGIC_BYTE;
        buf[1] = self.page_type as u8;
        buf[2..4].copy_from_slice(&self.flags.to_le_bytes());
        buf[4..8].copy_from_slice(&self.checksum.to_le_bytes());
        buf[8..12].copy_from_slice(&self.page_id.0.to_le_bytes());
        buf[12..16].copy_from_slice(&self.table_id.0.to_le_bytes());
        buf[16..24].copy_from_slice(&self.lsn.0.to_le_bytes());
        buf[24..28].copy_from_slice(&self.schema_version.to_le_bytes());
        buf[28..32].copy_from_slice(&0u32.to_le_bytes());
    }

    pub fn read_from(buf: &[u8], expected_page_id: Option<PageId>) -> Result<Self> {
        let err_id = expected_page_id.unwrap_or(PageId(0));
        if buf.len() < PAGE_HEADER_SIZE {
            return Err(Error::CorruptPage {
                page_id: err_id,
                reason: "buffer smaller than page header".into(),
            });
        }
        if buf[0] != PAGE_MAGIC_BYTE {
            return Err(Error::CorruptPage {
                page_id: err_id,
                reason: format!("invalid page magic byte 0x{:02x}", buf[0]),
            });
        }
        let page_id = PageId(u32::from_le_bytes(buf[8..12].try_into().unwrap()));
        if let Some(exp) = expected_page_id
            && exp != page_id
        {
            return Err(Error::CorruptPage {
                page_id: exp,
                reason: format!(
                    "header page_id mismatch: expected {}, got {}",
                    exp.0, page_id.0
                ),
            });
        }
        let page_type = PageType::from_u8(buf[1], page_id)?;
        let flags = u16::from_le_bytes(buf[2..4].try_into().unwrap());
        let checksum = u32::from_le_bytes(buf[4..8].try_into().unwrap());
        let table_id = TableId(u32::from_le_bytes(buf[12..16].try_into().unwrap()));
        let lsn = Lsn(u64::from_le_bytes(buf[16..24].try_into().unwrap()));
        let schema_version = u32::from_le_bytes(buf[24..28].try_into().unwrap());
        Ok(Self {
            page_type,
            flags,
            checksum,
            page_id,
            table_id,
            lsn,
            schema_version,
        })
    }

    #[inline]
    pub fn read_flags(buf: &[u8]) -> u16 {
        u16::from_le_bytes(buf[2..4].try_into().unwrap())
    }

    #[inline]
    pub fn read_lsn(buf: &[u8]) -> Lsn {
        Lsn(u64::from_le_bytes(buf[16..24].try_into().unwrap()))
    }

    #[inline]
    pub fn write_lsn(buf: &mut [u8], lsn: Lsn) {
        buf[16..24].copy_from_slice(&lsn.0.to_le_bytes());
    }

    #[inline]
    pub fn read_page_id(buf: &[u8]) -> PageId {
        PageId(u32::from_le_bytes(buf[8..12].try_into().unwrap()))
    }
}

/// Compute CRC32C of a page with bytes `4..8` (the checksum field) treated as zero.
pub fn compute_page_checksum(buf: &[u8]) -> u32 {
    let mut crc = crc32c(&buf[0..4]);
    crc = crate::checksum::crc32c_update(crc, &[0u8; 4]);
    crate::checksum::crc32c_update(crc, &buf[8..])
}

/// Stamp the page's CRC32C checksum into header bytes `4..8`.
pub fn stamp_page_checksum(buf: &mut [u8]) {
    let csum = compute_page_checksum(buf);
    buf[4..8].copy_from_slice(&csum.to_le_bytes());
}

/// The checksum of a page without what changes without a record in the log: the stored checksum and
/// the hints of a leaf. Clears both.
pub(crate) fn checksum_without_hints(buf: &mut [u8]) -> Result<u32> {
    if PageHeader::read_from(buf, None)?.page_type == PageType::PaxLeaf {
        pax_leaf::PaxLeafMut::open(buf)?.clear_hints();
    }
    buf[4..8].fill(0);
    Ok(compute_page_checksum(buf))
}

/// Verify that a page's stored checksum matches its contents.
pub fn verify_page_checksum(buf: &[u8], expected_page_id: Option<PageId>) -> Result<PageHeader> {
    let hdr = PageHeader::read_from(buf, expected_page_id)?;
    let actual = compute_page_checksum(buf);
    if actual != hdr.checksum {
        return Err(Error::CorruptPage {
            page_id: hdr.page_id,
            reason: format!(
                "CRC32C mismatch: stored 0x{:08x}, computed 0x{:08x}",
                hdr.checksum, actual
            ),
        });
    }
    Ok(hdr)
}

/// Free page list helpers (stores `next_free: PageId` at offset `32..36`).
pub fn init_free_page(buf: &mut [u8], page_id: PageId, next_free: PageId, lsn: Lsn) {
    buf.fill(0);
    PageHeader {
        page_type: PageType::Free,
        flags: 0,
        checksum: 0,
        page_id,
        table_id: TableId(0),
        lsn,
        schema_version: 0,
    }
    .write_to(buf);
    buf[32..36].copy_from_slice(&next_free.0.to_le_bytes());
    stamp_page_checksum(buf);
}

pub fn read_free_page_next(buf: &[u8]) -> PageId {
    PageId(u32::from_le_bytes(buf[32..36].try_into().unwrap()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn page_mutation_unwind_restores_allocation_and_allows_later_writes() {
        use std::panic::{AssertUnwindSafe, catch_unwind};

        for tracked in [false, true] {
            let mut page = PageBuf::new(8192);
            let original = page.as_slice().as_ptr();
            let result = catch_unwind(AssertUnwindSafe(|| {
                let mutate = |bytes: &mut [u8]| {
                    bytes[0] = 0xAA;
                    panic!("mutation failed");
                };
                if tracked {
                    page.with_mut_tracked(mutate);
                } else {
                    page.try_with_mut_inplace(mutate);
                }
            }));
            assert!(result.is_err());
            assert_eq!(page.len(), 8192);
            assert_eq!(page.as_slice().as_ptr(), original);
            assert_eq!(page[0], 0xAA);
            assert_eq!(page.try_with_mut_inplace(|bytes| bytes[1] = 0xBB), Some(()));
            assert_eq!(page[1], 0xBB);
        }

        let mut page = PageBuf::new(8192);
        let snapshot = page.arrow_buffer();
        let result = catch_unwind(AssertUnwindSafe(|| {
            page.with_mut_tracked(|bytes| {
                bytes[0] = 0xCC;
                panic!("CoW mutation failed");
            });
        }));
        assert!(result.is_err());
        assert_eq!(page.len(), 8192);
        assert_eq!(page[0], 0xCC);
        assert_eq!(snapshot[0], 0);
        assert_ne!(page.as_slice().as_ptr(), snapshot.as_ptr());
        assert_eq!(page.try_with_mut_inplace(|bytes| bytes[1] = 0xDD), Some(()));
        assert_eq!(page[1], 0xDD);
    }

    #[test]
    fn try_with_mut_inplace_skips_when_shared_without_copying() {
        let mut buf = PageBuf::new(8192);
        let orig_ptr = buf.as_slice().as_ptr();

        // Unique owner -> mutates in-place without reallocating.
        assert_eq!(
            buf.try_with_mut_inplace(|b| {
                b[0] = 0xAA;
                42
            }),
            Some(42)
        );
        assert_eq!(buf.as_slice().as_ptr(), orig_ptr);
        assert_eq!(buf[0], 0xAA);

        // Shared with an Arrow snapshot -> returns None and keeps original buffer intact.
        let snap = buf.arrow_buffer();
        assert!(buf.try_with_mut_inplace(|b| b[0] = 0xBB).is_none());
        assert_eq!(buf.as_slice().as_ptr(), orig_ptr);
        assert_eq!(buf[0], 0xAA);
        assert_eq!(snap.as_slice()[0], 0xAA);

        // Dropping the snapshot restores unique ownership.
        drop(snap);
        assert!(buf.try_with_mut_inplace(|b| b[0] = 0xCC).is_some());
        assert_eq!(buf.as_slice().as_ptr(), orig_ptr);
        assert_eq!(buf[0], 0xCC);
    }
}
