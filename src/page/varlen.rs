//! 3-tier 16-byte Apache Arrow `ByteView` (`VarSlot`) descriptor (Inline / Heap / Overflow)
//! and `OverflowPage` framing.
//!
//! Bit-for-bit identical to Arrow's `StringView` / `BinaryView` 128-bit view format:
//! - `len <= 12`: `len: u32`, followed by 12 inline bytes (zero-padded).
//! - `12 < len <= page_size / 8`, unless the row has too many such values: `len: u32`,
//!   `prefix: [u8; 4]`, `buf_idx = 0`, `offset = heap_off`.
//!   Because `buf_idx == 0` points directly to the PAX page's own `arrow_buffer::Buffer`,
//!   `StringViewArray` / `BinaryViewArray` projection is 100% zero-copy!
//! - all others: `len: u32`, `prefix: [u8; 4]`, `buf_idx = OVERFLOW_BUF_IDX (u32::MAX)`,
//!   `offset = first_overflow_page_id`.

use crate::error::{Error, Result};
use crate::page::{PAGE_HEADER_SIZE, PageHeader, PageType, Pod};
use crate::types::{Lsn, PageId, TableId};

pub const INLINE_MAX_LEN: usize = 12;
pub const HEAP_BUF_IDX: u32 = 0;
pub const OVERFLOW_BUF_IDX: u32 = u32::MAX;

pub const OVERFLOW_HEADER_SIZE: usize = 8; // next_page (u32) + data_len (u32)
pub const OVERFLOW_DATA_OFFSET: usize = PAGE_HEADER_SIZE + OVERFLOW_HEADER_SIZE;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VarKind {
    /// `len <= 12`: stored inline inside the 16-byte Arrow ByteView.
    Inline,
    /// `12 < len <= page_size / 8`, unless the row has too many such values: stored in this leaf page's local heap (`buf_idx == 0`).
    Heap,
    /// All others: stored in a chained `OverflowPage` sequence (`buf_idx == u32::MAX`).
    Overflow,
}

/// 16-byte Arrow-native `ByteView` descriptor stored in PAX `VarChar` / `VarBytes` column arrays.
#[repr(C, align(16))]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct VarSlot {
    pub raw: [u8; 16],
}

// SAFETY: VarSlot is #[repr(C, align(16))] wrapping [u8; 16] with no padding bytes.
unsafe impl Pod for VarSlot {}

impl VarSlot {
    /// Valid 0-length inline Arrow ByteView (all zeros).
    pub const EMPTY: VarSlot = VarSlot { raw: [0u8; 16] };

    #[inline]
    pub fn inline(bytes: &[u8]) -> Self {
        debug_assert!(bytes.len() <= INLINE_MAX_LEN);
        let mut raw = [0u8; 16];
        raw[0..4].copy_from_slice(&(bytes.len() as u32).to_le_bytes());
        raw[4..4 + bytes.len()].copy_from_slice(bytes);
        Self { raw }
    }

    #[inline]
    pub fn heap(bytes: &[u8], offset: u32) -> Self {
        debug_assert!(bytes.len() > INLINE_MAX_LEN);
        let mut raw = [0u8; 16];
        raw[0..4].copy_from_slice(&(bytes.len() as u32).to_le_bytes());
        raw[4..8].copy_from_slice(&bytes[0..4]); // 4-byte Arrow prefix
        raw[8..12].copy_from_slice(&HEAP_BUF_IDX.to_le_bytes());
        raw[12..16].copy_from_slice(&offset.to_le_bytes());
        Self { raw }
    }

    #[inline]
    pub fn overflow(bytes: &[u8], first_page: PageId) -> Self {
        debug_assert!(bytes.len() > INLINE_MAX_LEN);
        let mut raw = [0u8; 16];
        raw[0..4].copy_from_slice(&(bytes.len() as u32).to_le_bytes());
        raw[4..8].copy_from_slice(&bytes[0..4]); // 4-byte Arrow prefix
        raw[8..12].copy_from_slice(&OVERFLOW_BUF_IDX.to_le_bytes());
        raw[12..16].copy_from_slice(&first_page.0.to_le_bytes());
        Self { raw }
    }

    /// Construct a patched Arrow ByteView pointing to external buffer `buf_idx` at `offset`.
    #[inline]
    pub fn with_buffer_index(mut self, buf_idx: u32, offset: u32) -> Self {
        self.raw[8..12].copy_from_slice(&buf_idx.to_le_bytes());
        self.raw[12..16].copy_from_slice(&offset.to_le_bytes());
        self
    }

    #[inline]
    pub fn as_u128(self) -> u128 {
        u128::from_le_bytes(self.raw)
    }

    #[inline]
    pub fn len(self) -> usize {
        u32::from_le_bytes(self.raw[0..4].try_into().unwrap()) as usize
    }

    #[inline]
    pub fn is_empty(self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub fn buf_index(self) -> u32 {
        u32::from_le_bytes(self.raw[8..12].try_into().unwrap())
    }

    #[inline]
    pub fn offset_or_page(self) -> u32 {
        u32::from_le_bytes(self.raw[12..16].try_into().unwrap())
    }

    #[inline]
    pub fn prefix(self) -> [u8; 4] {
        self.raw[4..8].try_into().unwrap()
    }

    #[inline]
    pub fn kind(self) -> VarKind {
        if self.len() <= INLINE_MAX_LEN {
            VarKind::Inline
        } else if self.buf_index() == OVERFLOW_BUF_IDX {
            VarKind::Overflow
        } else {
            VarKind::Heap
        }
    }

    #[inline]
    pub fn inline_slice(&self) -> &[u8] {
        debug_assert!(self.len() <= INLINE_MAX_LEN);
        &self.raw[4..4 + self.len()]
    }

    #[inline]
    pub fn heap_offset(self) -> usize {
        debug_assert_eq!(self.kind(), VarKind::Heap);
        self.offset_or_page() as usize
    }

    #[inline]
    pub fn overflow_page(self) -> PageId {
        debug_assert_eq!(self.kind(), VarKind::Overflow);
        PageId(self.offset_or_page())
    }
}

/// Maximum byte size stored inside a PAX leaf's local heap before spilling to overflow pages. A row
/// with several long values spills shorter ones too, see `longest_in_leaf` in `pax_leaf.rs`.
#[inline]
pub const fn overflow_threshold(page_size: usize) -> usize {
    page_size / 8
}

/// Maximum payload capacity per single overflow page.
#[inline]
pub const fn overflow_page_capacity(page_size: usize) -> usize {
    page_size - OVERFLOW_DATA_OFFSET
}

/// Format an overflow page buffer with one chunk of payload bytes.
pub fn write_overflow_page(
    buf: &mut [u8],
    page_id: PageId,
    table_id: TableId,
    next_page: PageId,
    lsn: Lsn,
    data: &[u8],
) -> Result<()> {
    let cap = overflow_page_capacity(buf.len());
    if data.len() > cap {
        return Err(Error::CorruptPage {
            page_id,
            reason: format!("overflow chunk {} exceeds capacity {}", data.len(), cap),
        });
    }
    buf.fill(0);
    PageHeader {
        page_type: PageType::Overflow,
        flags: 0,
        checksum: 0,
        page_id,
        table_id,
        lsn,
        schema_version: 0,
    }
    .write_to(buf);
    buf[32..36].copy_from_slice(&next_page.0.to_le_bytes());
    buf[36..40].copy_from_slice(&(data.len() as u32).to_le_bytes());
    buf[OVERFLOW_DATA_OFFSET..OVERFLOW_DATA_OFFSET + data.len()].copy_from_slice(data);
    Ok(())
}

/// Read `(next_page, data_slice)` from an overflow page buffer.
pub fn read_overflow_page(buf: &[u8], page_id: PageId) -> Result<(PageId, &[u8])> {
    let hdr = PageHeader::read_from(buf, Some(page_id))?;
    if hdr.page_type != PageType::Overflow {
        return Err(Error::CorruptPage {
            page_id,
            reason: format!("expected Overflow page, got {:?}", hdr.page_type),
        });
    }
    let next_page = PageId(u32::from_le_bytes(buf[32..36].try_into().unwrap()));
    let data_len = u32::from_le_bytes(buf[36..40].try_into().unwrap()) as usize;
    let end = OVERFLOW_DATA_OFFSET + data_len;
    if end > buf.len() {
        return Err(Error::CorruptPage {
            page_id,
            reason: format!("overflow data_len {data_len} out of bounds"),
        });
    }
    Ok((next_page, &buf[OVERFLOW_DATA_OFFSET..end]))
}
