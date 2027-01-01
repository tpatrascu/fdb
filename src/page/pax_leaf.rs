//! Arrow-native Mutable PAX (Partition Attributes Across) leaf page.
//!
//! Features:
//! - 16-byte aligned bitmaps & column arrays inside 64-byte aligned `arrow_buffer::Buffer` frames.
//! - Native Apache Arrow validity bitmaps (`1 = valid, 0 = null`), 1-bit packed `Bool`,
//!   and 16-byte Arrow `ByteView` (`StringViewArray` / `BinaryViewArray`) descriptors.
//! - Zero-copy `to_arrow_record_batch(...)` projection directly over the buffer pool's `Buffer`.
//! - O(1) bitmap slot allocation, heap compaction with adaptive `slot_capacity` resizing,
//!   MVCC dead-slot vacuuming, and version-co-located leaf splitting.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array,
    RecordBatch, StringViewArray, TimestampMicrosecondArray, UInt64Array,
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, ScalarBuffer};

use crate::error::{Error, Result};
use crate::page::varlen::{INLINE_MAX_LEN, VarKind, VarSlot, overflow_threshold};
use crate::page::{
    MAX_PAGE_SIZE, PAGE_HEADER_SIZE, PageBuf, PageHeader, PageType, Pod, align_up, aligned_slice,
    aligned_slice_mut, stamp_page_checksum,
};
use crate::types::{ColumnDef, DataType, Lsn, PageId, RowId, TableId, TableSchema, TxnId, Value};

pub const PAX_LEAF_HEADER_OFFSET: usize = PAGE_HEADER_SIZE; // 32
pub const PAX_LEAF_HEADER_SIZE: usize = 56; // 32..88
const PAX_LEAF_HEADER_END: usize = PAX_LEAF_HEADER_OFFSET + PAX_LEAF_HEADER_SIZE; // 88
/// The `xmin` hints begin here, before the column directory. Hints change without a record in the
/// log, so recovery cannot repair a leaf of which only some of them have reached the disk. All that
/// they change (these, `max_commit_ts` and the checksum) must therefore be in the first
/// [`ATOMIC_WRITE_BYTES`].
pub const PAX_XMIN_HINT_OFFSET: usize = align_up(PAX_LEAF_HEADER_END, COL_ALIGN); // 96
/// Every disk writes at least this much as a whole.
pub const ATOMIC_WRITE_BYTES: usize = 512;
/// `row_ids`, `xmin` and `xmax` alone take this much for each slot.
const MIN_SLOT_BYTES: usize = 24;
pub const MIN_SLOT_CAPACITY: usize = 4;
pub const DEFAULT_AVG_VARLEN_BUDGET: u32 = 32;
pub const COL_ALIGN: usize = 16;

/// Bytes that each bitmap takes in a leaf with `slots` slots.
const fn bitmap_stride_of(slots: usize) -> usize {
    align_up(slots.div_ceil(64) * 8, COL_ALIGN)
}

// The hints of the largest leaf are written as a whole, and so are those of all others.
const _: () = assert!(
    PAX_XMIN_HINT_OFFSET + bitmap_stride_of(MAX_PAGE_SIZE / MIN_SLOT_BYTES) <= ATOMIC_WRITE_BYTES
);

/// 8-byte column directory entry stored at `PaxLayout::col_dir_off + col * 8`.
#[repr(C)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ColumnDirEntry {
    pub value_offset: u32,
    /// Offset to Arrow validity bitmap (`1 = valid, 0 = null`), or `0` if `NOT NULL`.
    pub validity_bitmap_offset: u32,
}

// SAFETY: ColumnDirEntry is #[repr(C)] containing two u32 fields with no padding.
unsafe impl Pod for ColumnDirEntry {}

/// Precomputed 16-byte aligned layout for an Arrow-native `PaxLeaf` page.
#[derive(Debug, Clone)]
pub struct PaxLayout {
    pub page_size: usize,
    pub slot_capacity: usize,
    pub bitmap_words: usize,
    pub bitmap_stride: usize,
    pub num_columns: usize,
    pub xmin_hint_off: usize,
    pub col_dir_off: usize,
    pub occupancy_off: usize,
    pub xmax_hint_off: usize,
    pub col_dir: Vec<ColumnDirEntry>,
    pub row_ids_off: usize,
    pub xmin_off: usize,
    pub xmax_off: usize,
    pub heap_lower: usize,
}

impl PaxLayout {
    /// Compute optimal PAX page layout for `schema` inside `page_size`.
    pub fn compute(page_size: usize, schema: &TableSchema, avg_varlen_budget: u32) -> Result<Self> {
        let varlen_col_count = schema
            .columns
            .iter()
            .filter(|c| c.data_type.is_varlen())
            .count();

        // Strings <= 12B live inline inside the 16-byte Arrow ByteView; reserve budget for > 12B heap strings.
        let varlen_reserve_per_row = varlen_col_count * (avg_varlen_budget as usize);
        let max_candidate = (page_size / MIN_SLOT_BYTES).min(u16::MAX as usize);

        let mut lo = MIN_SLOT_CAPACITY;
        let mut hi = max_candidate;
        let mut best: Option<PaxLayout> = None;

        while lo <= hi {
            let mid = lo + (hi - lo) / 2;
            let layout = Self::try_for_capacity(page_size, schema, mid);
            let min_heap_reserve = if varlen_col_count > 0 {
                let desired = mid.saturating_mul(varlen_reserve_per_row);
                let floor = overflow_threshold(page_size) + 64;
                desired.max(floor)
            } else {
                0
            };
            if layout.heap_lower + min_heap_reserve <= page_size {
                best = Some(layout);
                lo = mid + 1;
            } else {
                if mid == 0 {
                    break;
                }
                hi = mid - 1;
            }
        }

        if let Some(layout) = best {
            return Ok(layout);
        }

        let fallback = Self::try_for_capacity(page_size, schema, MIN_SLOT_CAPACITY);
        let min_needed = if varlen_col_count > 0 { 128 } else { 0 };
        if fallback.heap_lower + min_needed <= page_size {
            return Ok(fallback);
        }

        Err(Error::InvalidSchema(format!(
            "schema '{}' too wide for page_size {}",
            schema.name, page_size
        )))
    }

    /// Compute exact 16-byte aligned offsets for a given `slot_capacity` `N`.
    pub fn try_for_capacity(page_size: usize, schema: &TableSchema, n: usize) -> Self {
        let num_columns = schema.columns.len();
        let bitmap_words = n.div_ceil(64);
        let bitmap_stride = bitmap_stride_of(n);

        let xmin_hint_off = PAX_XMIN_HINT_OFFSET;
        let col_dir_off = xmin_hint_off + bitmap_stride;
        let dir_end = col_dir_off + num_columns * std::mem::size_of::<ColumnDirEntry>();
        let mut cursor = align_up(dir_end, COL_ALIGN);

        let occupancy_off = cursor;
        cursor += bitmap_stride;
        let xmax_hint_off = cursor;
        cursor += bitmap_stride;

        let mut col_dir = vec![ColumnDirEntry::default(); num_columns];
        for (i, col) in schema.columns.iter().enumerate() {
            if col.nullable {
                col_dir[i].validity_bitmap_offset = cursor as u32;
                cursor += bitmap_stride;
            }
        }

        let sys_stride = align_up(n * 8, COL_ALIGN);
        let row_ids_off = cursor;
        cursor += sys_stride;
        let xmin_off = cursor;
        cursor += sys_stride;
        let xmax_off = cursor;
        cursor += sys_stride;

        for (i, col) in schema.columns.iter().enumerate() {
            cursor = align_up(cursor, COL_ALIGN);
            col_dir[i].value_offset = cursor as u32;
            cursor += col.data_type.array_byte_len(n);
        }

        let heap_lower = align_up(cursor, COL_ALIGN);

        Self {
            page_size,
            slot_capacity: n,
            bitmap_words,
            bitmap_stride,
            num_columns,
            xmin_hint_off,
            col_dir_off,
            occupancy_off,
            xmax_hint_off,
            col_dir,
            row_ids_off,
            xmin_off,
            xmax_off,
            heap_lower,
        }
    }
}

/// Most bytes that one row keeps in the heap of its leaf. Its longest values go to overflow pages
/// if it has more.
///
/// A leaf keeps all versions of a row, so an update needs room for two of them.
fn row_heap_limit(page_size: usize, schema: &TableSchema) -> usize {
    let empty = PaxLayout::try_for_capacity(page_size, schema, MIN_SLOT_CAPACITY);
    (page_size / 4).min(page_size.saturating_sub(empty.heap_lower) / 3)
}

/// The longest value that a row with `values` keeps in its leaf. All longer ones go to overflow
/// pages.
pub(crate) fn longest_in_leaf<'v>(
    page_size: usize,
    schema: &TableSchema,
    values: impl IntoIterator<Item = &'v Value, IntoIter: Clone>,
) -> usize {
    let values = values.into_iter();
    let mut longest = overflow_threshold(page_size);
    let in_heap = |longest: usize| {
        (values.clone().map(varlen_bytes))
            .filter(move |&len| len > INLINE_MAX_LEN && len <= longest)
    };
    let mut total: usize = in_heap(longest).sum();
    // Usually a row is so short that the exact limit does not matter.
    let fixed_at_most = 512 + 128 * schema.columns.len();
    if total <= page_size / 4 && 3 * total + fixed_at_most <= page_size {
        return longest;
    }
    let limit = row_heap_limit(page_size, schema);
    while total > limit {
        longest = in_heap(longest).max().expect("the total is not zero") - 1;
        total = in_heap(longest).sum();
    }
    longest
}

/// The longest default of `added` columns that the rows of a leaf keep in it, see
/// [`longest_in_leaf`]. So a row has room for its own values, these, and another version.
fn longest_default_in_leaf(page_size: usize, schema: &TableSchema, added: &[ColumnDef]) -> usize {
    let defaults = added.iter().filter_map(|column| column.default.as_ref());
    longest_in_leaf(page_size, schema, defaults)
}

/// The row for which a leaf is rebuilt or split.
#[derive(Debug, Clone, Copy)]
pub struct IncomingRow {
    pub row_id: RowId,
    /// What it needs in the heap of the leaf.
    pub heap_bytes: usize,
}

impl IncomingRow {
    pub fn new(page_size: usize, schema: &TableSchema, row_id: RowId, values: &[Value]) -> Self {
        let longest = longest_in_leaf(page_size, schema, values);
        let heap_bytes = values.iter().map(|v| value_heap_bytes(v, longest)).sum();
        Self { row_id, heap_bytes }
    }
}

/// Callback used when writing a value that does not stay in the leaf, see [`longest_in_leaf`].
pub trait OverflowWriter {
    fn write_overflow(&mut self, table_id: TableId, data: &[u8]) -> Result<PageId>;

    /// Whether there can be overflow pages. Recovery repeats only writes that had none.
    fn is_available(&self) -> bool {
        true
    }

    /// Release a chain written for a slot that failed before publication.
    fn discard_overflow(&mut self, _first: PageId) -> Result<()> {
        Ok(())
    }
}

/// Callback used when reading an overflow value chain.
pub trait OverflowReader {
    fn read_overflow(&self, first_page: PageId, total_len: usize) -> Result<Vec<u8>>;
}

/// No-op overflow writer for contexts that do not expect overflow values.
pub struct NoOverflowWriter;
impl OverflowWriter for NoOverflowWriter {
    fn is_available(&self) -> bool {
        false
    }

    fn write_overflow(&mut self, _table_id: TableId, data: &[u8]) -> Result<PageId> {
        Err(Error::Unsupported(format!(
            "overflow write of {} bytes attempted without OverflowWriter",
            data.len()
        )))
    }
}

/// No-op overflow reader for pages without overflow values.
pub struct NoOverflowReader;
impl OverflowReader for NoOverflowReader {
    fn read_overflow(&self, first_page: PageId, _total_len: usize) -> Result<Vec<u8>> {
        Err(Error::Unsupported(format!(
            "overflow read of page {} attempted without OverflowReader",
            first_page.0
        )))
    }
}

/// Read-only zero-copy view over an Arrow-native `PaxLeaf` page buffer.
pub struct PaxLeafRef<'a> {
    buf: &'a [u8],
}

impl<'a> PaxLeafRef<'a> {
    /// Structurally validate an untrusted page buffer and open a read view over it.
    ///
    /// Checks everything decidable *without a schema*: header type, 16-byte base alignment,
    /// slot/delete counts, column-directory bounds, bitmap and system-array placement, heap
    /// fences, and that column value offsets are aligned, strictly ascending and end at or
    /// before `heap_lower`.
    ///
    /// **Not** checked here, because it cannot be: whether each column's extent is wide enough
    /// for the element type the *schema* gives that column. A page this accepts can still have,
    /// say, an `Int64` column whose `slot_capacity * 8` bytes do not fit. Reading it through the
    /// infallible `col_slice` / `bool_col_bitmap` / `var_slots` accessors would then trip
    /// `aligned_slice`'s assertions. Every schema-taking operation in this module therefore
    /// either calls [`Self::validate_for_schema`] first or uses the `try_*` accessors (F-042).
    pub fn new(buf: &'a [u8]) -> Result<Self> {
        let hdr = PageHeader::read_from(buf, None)?;
        if hdr.page_type != PageType::PaxLeaf {
            return Err(Error::CorruptPage {
                page_id: hdr.page_id,
                reason: format!("expected PaxLeaf, got {:?}", hdr.page_type),
            });
        }
        let corrupt = |reason: &str| Error::CorruptPage {
            page_id: hdr.page_id,
            reason: reason.into(),
        };
        if buf.len() < PAX_LEAF_HEADER_END || !(buf.as_ptr() as usize).is_multiple_of(COL_ALIGN) {
            return Err(corrupt("truncated or unaligned PAX leaf header"));
        }
        let leaf = Self { buf };
        let n = leaf.slot_capacity();
        let dir_end = leaf.col_dir_end();
        if n == 0
            || leaf.occupied_count() > n
            || leaf.active_delete_count() as usize > leaf.occupied_count()
            || dir_end > buf.len()
        {
            return Err(corrupt(
                "invalid PAX slot counts or column directory bounds",
            ));
        }
        let bitmap_stride = leaf.bitmap_stride();
        let bitmap_end = leaf.bitmaps_start() + 2 * bitmap_stride;
        if bitmap_end > buf.len() {
            return Err(corrupt("PAX bitmaps exceed page bounds"));
        }
        // Nullable bitmaps are stored in column order immediately after the `xmax` hints.
        let mut nullable_end = bitmap_end;
        for entry in leaf.col_dir() {
            if entry.validity_bitmap_offset != 0 {
                if entry.validity_bitmap_offset as usize != nullable_end {
                    return Err(corrupt("invalid PAX validity bitmap offset"));
                }
                nullable_end += bitmap_stride;
            }
        }
        let system_end = nullable_end + 3 * leaf.sys_array_stride();
        if system_end > leaf.heap_lower()
            || leaf.heap_lower() > leaf.heap_upper()
            || leaf.heap_upper() > buf.len()
        {
            return Err(corrupt("invalid PAX system array or heap bounds"));
        }
        // Column value arrays must be `COL_ALIGN`-aligned, strictly ascending with at least one
        // minimum-size array between consecutive offsets, and end at or before `heap_lower`.
        //
        // Together those three conditions establish the extent invariant
        // [`Self::col_value_extent`] relies on: for every column, `value_offset` < the next
        // column's `value_offset` (or `heap_lower` for the last), and that bound is <=
        // `heap_lower <= heap_upper <= buf.len()`. So each column's *declared* region always
        // lies inside the page. That is the strongest statement possible here, because `new` is
        // handed a bare page with no schema and the smallest legal array -- a packed `Bool` --
        // is only `bitmap_stride` bytes, while an `f64` or varlen column needs
        // `slot_capacity * {8,16}`. Whether an extent is wide enough for the column's *actual*
        // element type is therefore checked where `T` is known, by
        // [`Self::validate_for_schema`] and the `try_*` accessors (F-042).
        let mut values_end = system_end;
        for entry in leaf.col_dir() {
            let off = entry.value_offset as usize;
            // Without a schema, a packed Bool array is the minimum possible value array.
            let end = off
                .checked_add(bitmap_stride)
                .ok_or_else(|| corrupt("PAX column value offset overflow"))?;
            if !off.is_multiple_of(COL_ALIGN) || off < values_end || end > leaf.heap_lower() {
                return Err(corrupt("invalid PAX column value offset"));
            }
            values_end = end;
        }
        Ok(leaf)
    }

    #[inline]
    pub fn raw_bytes(&self) -> &'a [u8] {
        self.buf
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
    pub fn schema_version(&self) -> u32 {
        u32::from_le_bytes(self.buf[24..28].try_into().unwrap())
    }

    #[inline]
    pub fn prev_leaf(&self) -> PageId {
        PageId(u32::from_le_bytes(self.buf[32..36].try_into().unwrap()))
    }

    #[inline]
    pub fn next_leaf(&self) -> PageId {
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

    /// The last leaf if all row IDs before it are used up. No row fits between its fences.
    pub(crate) fn is_terminal_sentinel(&self) -> bool {
        let last = RowId(u64::MAX);
        self.min_key() == last && self.max_key() == last && self.next_leaf().is_none()
    }

    /// Check the half-open fence at a scan continuation. Descent may land
    /// inside the first leaf. A sibling must start exactly at the prior fence.
    pub(crate) fn validate_scan_fence(&self, cursor: RowId, descended: bool) -> Result<()> {
        let start = self.min_key();
        let end = self.max_key();
        if start > cursor
            || end <= cursor
            || (!descended && start != cursor)
            || (self.next_leaf().is_none() && end != RowId(u64::MAX))
        {
            return Err(Error::CorruptPage {
                page_id: self.page_id(),
                reason: format!(
                    "PAX leaf fence [{}, {}) does not continue scan at {}",
                    start.0, end.0, cursor.0
                ),
            });
        }
        Ok(())
    }

    #[inline]
    pub fn slot_capacity(&self) -> usize {
        u16::from_le_bytes(self.buf[56..58].try_into().unwrap()) as usize
    }

    #[inline]
    pub fn occupied_count(&self) -> usize {
        u16::from_le_bytes(self.buf[58..60].try_into().unwrap()) as usize
    }

    /// Physical live-row approximation used by the morsel planner.
    pub(crate) fn estimated_live_rows(&self) -> usize {
        self.occupied_count()
            .saturating_sub(self.active_delete_count() as usize)
    }

    #[inline]
    pub fn num_columns(&self) -> usize {
        u16::from_le_bytes(self.buf[60..62].try_into().unwrap()) as usize
    }

    #[inline]
    pub fn overflow_ref_count(&self) -> u16 {
        u16::from_le_bytes(self.buf[62..64].try_into().unwrap())
    }

    #[inline]
    pub fn heap_lower(&self) -> usize {
        u32::from_le_bytes(self.buf[64..68].try_into().unwrap()) as usize
    }

    #[inline]
    pub fn heap_upper(&self) -> usize {
        u32::from_le_bytes(self.buf[68..72].try_into().unwrap()) as usize
    }

    #[inline]
    pub fn heap_dead_bytes(&self) -> usize {
        u32::from_le_bytes(self.buf[72..76].try_into().unwrap()) as usize
    }

    #[inline]
    pub fn active_delete_count(&self) -> u32 {
        u32::from_le_bytes(self.buf[76..80].try_into().unwrap())
    }

    #[inline]
    pub fn max_commit_ts(&self) -> u64 {
        u64::from_le_bytes(self.buf[80..88].try_into().unwrap())
    }

    #[inline]
    pub fn free_heap_bytes(&self) -> usize {
        self.heap_upper().saturating_sub(self.heap_lower())
    }

    #[inline]
    pub fn used_heap_bytes(&self) -> usize {
        self.buf.len().saturating_sub(self.heap_upper())
    }

    #[inline]
    pub fn col_dir(&self) -> &'a [ColumnDirEntry] {
        aligned_slice(self.buf, self.col_dir_offset(), self.num_columns())
    }

    #[inline]
    pub fn bitmap_words(&self) -> usize {
        self.slot_capacity().div_ceil(64)
    }

    #[inline]
    fn bitmap_stride(&self) -> usize {
        bitmap_stride_of(self.slot_capacity())
    }

    #[inline]
    fn sys_array_stride(&self) -> usize {
        align_up(self.slot_capacity() * 8, COL_ALIGN)
    }

    #[inline]
    fn col_dir_offset(&self) -> usize {
        PAX_XMIN_HINT_OFFSET + self.bitmap_stride()
    }

    #[inline]
    fn col_dir_end(&self) -> usize {
        self.col_dir_offset() + self.num_columns() * std::mem::size_of::<ColumnDirEntry>()
    }

    /// Where the bitmaps after the column directory begin: occupancy, `xmax` hints and validity.
    #[inline]
    fn bitmaps_start(&self) -> usize {
        align_up(self.col_dir_end(), COL_ALIGN)
    }

    #[inline]
    fn system_arrays_start(&self) -> usize {
        let nullable_count = self
            .col_dir()
            .iter()
            .filter(|e| e.validity_bitmap_offset != 0)
            .count();
        self.bitmaps_start() + (2 + nullable_count) * self.bitmap_stride()
    }

    #[inline]
    pub fn occupancy_bitmap(&self) -> &'a [u64] {
        aligned_slice(self.buf, self.bitmaps_start(), self.bitmap_words())
    }

    #[inline]
    pub fn xmin_hint_bitmap(&self) -> &'a [u64] {
        aligned_slice(self.buf, PAX_XMIN_HINT_OFFSET, self.bitmap_words())
    }

    #[inline]
    pub fn xmax_hint_bitmap(&self) -> &'a [u64] {
        let off = self.bitmaps_start() + self.bitmap_stride();
        aligned_slice(self.buf, off, self.bitmap_words())
    }

    /// Return `true` iff every occupied slot on this page has its `xmin_committed_hint` bit set.
    #[inline]
    pub fn all_occupied_xmin_hinted(&self) -> bool {
        let occ = self.occupancy_bitmap();
        let hints = self.xmin_hint_bitmap();
        occ.iter().zip(hints.iter()).all(|(&o, &h)| (o & h) == o)
    }

    /// Count how many occupied slots currently have `xmin_committed_hint` set.
    #[inline]
    pub fn hinted_xmin_count(&self) -> usize {
        let occ = self.occupancy_bitmap();
        let hints = self.xmin_hint_bitmap();
        occ.iter()
            .zip(hints.iter())
            .map(|(&o, &h)| (o & h).count_ones() as usize)
            .sum()
    }

    /// Arrow-native validity bitmap (`1 = valid / non-null`, `0 = NULL`).
    #[inline]
    pub fn validity_bitmap(&self, col_idx: usize) -> Option<&'a [u64]> {
        let off = self.col_dir().get(col_idx)?.validity_bitmap_offset as usize;
        if off == 0 {
            None
        } else {
            Some(aligned_slice(self.buf, off, self.bitmap_words()))
        }
    }

    #[inline]
    pub fn row_ids_offset(&self) -> usize {
        self.system_arrays_start()
    }

    #[inline]
    pub fn row_ids(&self) -> &'a [u64] {
        aligned_slice(self.buf, self.row_ids_offset(), self.slot_capacity())
    }

    #[inline]
    pub fn xmins(&self) -> &'a [u64] {
        let off = self.system_arrays_start() + self.sys_array_stride();
        aligned_slice(self.buf, off, self.slot_capacity())
    }

    #[inline]
    pub fn xmaxs(&self) -> &'a [u64] {
        let off = self.system_arrays_start() + 2 * self.sys_array_stride();
        aligned_slice(self.buf, off, self.slot_capacity())
    }

    /// Byte range `[start, end)` the column directory reserves for column `col_idx`'s value
    /// array: from its own `value_offset` up to the next column's array, or up to `heap_lower`
    /// for the last column.
    ///
    /// [`Self::new`] validates that `value_offset`s are `COL_ALIGN`-aligned, ascend by at least
    /// one minimum-size array, and end at or before `heap_lower <= heap_upper <= buf.len()`.
    /// Those conditions make `start < end <= buf.len()` for every column, so the returned range
    /// always lies inside the page buffer -- which is what lets [`Self::checked_col_start`] use
    /// `end - start` as a trustworthy capacity.
    #[inline]
    pub fn col_value_extent(&self, col_idx: usize) -> Option<(usize, usize)> {
        let dir = self.col_dir();
        let start = dir.get(col_idx)?.value_offset as usize;
        let end = match dir.get(col_idx + 1) {
            Some(next) => next.value_offset as usize,
            None => self.heap_lower(),
        };
        Some((start, end))
    }

    /// Start offset of column `col_idx`'s value array, after verifying the column directory
    /// really reserves `need` bytes for it. `what` names the read for the error message.
    fn checked_col_start(&self, col_idx: usize, need: usize, what: &str) -> Result<usize> {
        let corrupt = |reason: String| Error::CorruptPage {
            page_id: self.page_id(),
            reason,
        };
        let (start, end) = self.col_value_extent(col_idx).ok_or_else(|| {
            corrupt(format!(
                "PAX column {col_idx} is outside the column directory ({} columns)",
                self.num_columns()
            ))
        })?;
        let avail = end.checked_sub(start).ok_or_else(|| {
            corrupt(format!(
                "PAX column {col_idx} has a descending directory extent [{start}..{end})"
            ))
        })?;
        if need > avail {
            return Err(corrupt(format!(
                "PAX column {col_idx} needs {need} bytes for {what}, but its column \
                 directory extent [{start}..{end}) reserves only {avail}"
            )));
        }
        Ok(start)
    }

    /// Verify every column's value array fits the extent the column directory reserves for it,
    /// for the element widths `schema` implies.
    ///
    /// This is the half of column validation [`Self::new`] cannot perform. `new` has no schema,
    /// so the strongest it can say is that each array starts `COL_ALIGN`-aligned inside its own
    /// extent and is at least one packed-`Bool` array wide. A crafted `value_offset` can still
    /// leave an `Int64`/`Float64`/varlen column's `slot_capacity * {8,16}` bytes running past
    /// that extent, which would trip `aligned_slice`'s bounds assertion mid-read -- a panic on
    /// the WAL redo path, where [`Error::CorruptPage`] is required (F-042).
    ///
    /// Call this once wherever an untrusted page is first paired with a schema; afterwards the
    /// infallible `col_slice` / `bool_col_bitmap` / `var_slots` accessors are sound for that
    /// schema. Columns at or beyond `num_columns()` are trailing `ALTER TABLE ADD COLUMN`
    /// additions this page does not store at all, so they are skipped -- readers synthesize
    /// their defaults instead of touching the page.
    pub fn validate_for_schema(&self, schema: &TableSchema) -> Result<()> {
        let cap = self.slot_capacity();
        for (col_idx, col) in schema.columns.iter().enumerate().take(self.num_columns()) {
            let need = col.data_type.array_byte_len(cap);
            self.checked_col_start(col_idx, need, &format!("{cap} x {:?}", col.data_type))?;
        }
        Ok(())
    }

    /// Zero-copy typed view of column `col_idx`'s value array.
    ///
    /// # Panics
    /// Asserts (via `aligned_slice`) if `slot_capacity * size_of::<T>()` does not fit the
    /// extent the column directory reserves. That is sound only once the page has been checked
    /// against the schema that chose `T` -- see [`Self::validate_for_schema`]. Use
    /// [`Self::try_col_slice`] on any path that has not done so.
    #[inline]
    pub fn col_slice<T: Pod>(&self, col_idx: usize) -> &'a [T] {
        let off = self.col_dir()[col_idx].value_offset as usize;
        aligned_slice(self.buf, off, self.slot_capacity())
    }

    /// Checked [`Self::col_slice`]: reports [`Error::CorruptPage`] rather than asserting when
    /// `slot_capacity * size_of::<T>()` does not fit the column's directory extent (F-042).
    #[inline]
    pub fn try_col_slice<T: Pod>(&self, col_idx: usize) -> Result<&'a [T]> {
        let cap = self.slot_capacity();
        let need = cap
            .checked_mul(std::mem::size_of::<T>())
            .ok_or_else(|| Error::CorruptPage {
                page_id: self.page_id(),
                reason: format!("PAX column {col_idx} array byte length overflows usize"),
            })?;
        let off = self.checked_col_start(
            col_idx,
            need,
            &format!("{cap} x {}", std::any::type_name::<T>()),
        )?;
        Ok(aligned_slice(self.buf, off, cap))
    }

    /// 1-bit packed `Bool` column array.
    ///
    /// # Panics
    /// Same contract as [`Self::col_slice`]; [`Self::try_bool_col_bitmap`] is the checked form.
    #[inline]
    pub fn bool_col_bitmap(&self, col_idx: usize) -> &'a [u64] {
        let off = self.col_dir()[col_idx].value_offset as usize;
        aligned_slice(self.buf, off, self.bitmap_words())
    }

    /// Checked [`Self::bool_col_bitmap`] (F-042).
    #[inline]
    pub fn try_bool_col_bitmap(&self, col_idx: usize) -> Result<&'a [u64]> {
        let words = self.bitmap_words();
        let off = self.checked_col_start(col_idx, words * 8, &format!("{words} bitmap words"))?;
        Ok(aligned_slice(self.buf, off, words))
    }

    /// # Panics
    /// Same contract as [`Self::col_slice`]; [`Self::try_var_slots`] is the checked form.
    #[inline]
    pub fn var_slots(&self, col_idx: usize) -> &'a [VarSlot] {
        self.col_slice::<VarSlot>(col_idx)
    }

    /// Checked [`Self::var_slots`] (F-042).
    #[inline]
    pub fn try_var_slots(&self, col_idx: usize) -> Result<&'a [VarSlot]> {
        self.try_col_slice::<VarSlot>(col_idx)
    }

    #[inline]
    pub fn is_occupied(&self, slot: usize) -> bool {
        bitmap_get(self.occupancy_bitmap(), slot)
    }

    #[inline]
    pub fn is_null(&self, col_idx: usize, slot: usize) -> bool {
        match self.validity_bitmap(col_idx) {
            Some(bm) => !bitmap_get(bm, slot), // Arrow native: 1 = valid, 0 = null
            None => false,
        }
    }

    /// Scan the contiguous `row_ids` array for all occupied slots matching `target`.
    pub fn find_slots_for_row_id(&self, target: RowId, out: &mut Vec<u16>) {
        out.clear();
        let row_ids = self.row_ids();
        let occ = self.occupancy_bitmap();
        let cap = self.slot_capacity();
        for (word_idx, &w) in occ.iter().enumerate() {
            let mut word = w;
            let base = word_idx * 64;
            while word != 0 {
                let slot = base + word.trailing_zeros() as usize;
                if slot < cap && row_ids[slot] == target.0 {
                    out.push(slot as u16);
                }
                word &= word - 1;
            }
        }
    }

    /// Borrow the bytes of a `VarKind::Heap` slot (zero-copy). The position and length come from the
    /// page and can be damaged: [`Self::new`] and [`Self::validate_for_schema`] do not check them.
    #[inline]
    pub fn heap_slice(&self, vs: VarSlot) -> Result<&'a [u8]> {
        debug_assert_eq!(vs.kind(), VarKind::Heap);
        let off = vs.heap_offset();
        let end = off + vs.len();
        if off < self.heap_upper() || end > self.buf.len() {
            return Err(Error::CorruptPage {
                page_id: self.page_id(),
                reason: format!("varlen heap slice [{off}..{end}) out of bounds"),
            });
        }
        Ok(&self.buf[off..end])
    }

    /// Read any `VarSlot` value, transparently following overflow chains when needed.
    pub fn read_varbytes(&self, vs: VarSlot, overflow: &dyn OverflowReader) -> Result<Vec<u8>> {
        match vs.kind() {
            VarKind::Inline => Ok(vs.inline_slice().to_vec()),
            VarKind::Heap => Ok(self.heap_slice(vs)?.to_vec()),
            VarKind::Overflow => overflow.read_overflow(vs.overflow_page(), vs.len()),
        }
    }

    /// Read a single column value at `slot` (supporting schema evolution for trailing columns).
    pub fn read_value(
        &self,
        schema: &TableSchema,
        col_idx: usize,
        slot: usize,
        overflow: &dyn OverflowReader,
    ) -> Result<Value> {
        let col = &schema.columns[col_idx];
        if col_idx >= self.num_columns() {
            return Ok(col.default.clone().unwrap_or(Value::Null));
        }
        if self.is_null(col_idx, slot) {
            return Ok(Value::Null);
        }
        // Checked accessors throughout: this is the generic read path for untrusted pages
        // (WAL redo, point gets, index VACUUM, scans), so an under-sized column extent has to
        // surface as `CorruptPage` rather than an `aligned_slice` assertion failure (F-042).
        match col.data_type {
            DataType::Bool => Ok(Value::Bool(bitmap_get(
                self.try_bool_col_bitmap(col_idx)?,
                slot,
            ))),
            DataType::Int32 => Ok(Value::Int32(self.try_col_slice::<i32>(col_idx)?[slot])),
            DataType::Int64 => Ok(Value::Int64(self.try_col_slice::<i64>(col_idx)?[slot])),
            DataType::UInt64 => Ok(Value::UInt64(self.try_col_slice::<u64>(col_idx)?[slot])),
            DataType::Float32 => Ok(Value::Float32(self.try_col_slice::<f32>(col_idx)?[slot])),
            DataType::Float64 => Ok(Value::Float64(self.try_col_slice::<f64>(col_idx)?[slot])),
            DataType::Timestamp => Ok(Value::Timestamp(self.try_col_slice::<i64>(col_idx)?[slot])),
            DataType::VarChar => {
                let vs = self.try_var_slots(col_idx)?[slot];
                let bytes = self.read_varbytes(vs, overflow)?;
                let s = String::from_utf8(bytes).map_err(|e| Error::CorruptPage {
                    page_id: self.page_id(),
                    reason: format!("invalid UTF-8 in VarChar column '{}': {e}", col.name),
                })?;
                Ok(Value::VarChar(s))
            }
            DataType::VarBytes => {
                let vs = self.try_var_slots(col_idx)?[slot];
                let bytes = self.read_varbytes(vs, overflow)?;
                Ok(Value::VarBytes(bytes))
            }
            DataType::List { .. } => {
                let bytes = self.read_varbytes(self.try_var_slots(col_idx)?[slot], overflow)?;
                super::list::decode_pax_list(col.data_type, &bytes).map_err(|e| {
                    Error::CorruptPage {
                        page_id: self.page_id(),
                        reason: format!("invalid array column '{}': {e}", col.name),
                    }
                })
            }
        }
    }

    /// Read a projected set of columns (or all columns if `projection` is `None`) at `slot`.
    pub fn read_row(
        &self,
        schema: &TableSchema,
        slot: usize,
        projection: Option<&[usize]>,
        overflow: &dyn OverflowReader,
    ) -> Result<Vec<Value>> {
        match projection {
            Some(cols) => {
                let mut vals = Vec::with_capacity(cols.len());
                for &c in cols {
                    vals.push(self.read_value(schema, c, slot, overflow)?);
                }
                Ok(vals)
            }
            None => {
                let mut vals = Vec::with_capacity(schema.columns.len());
                for c in 0..schema.columns.len() {
                    vals.push(self.read_value(schema, c, slot, overflow)?);
                }
                Ok(vals)
            }
        }
    }

    /// The value of a column at `slot` for statistics, without reading overflow pages. The number
    /// of its first page stands for a value on these. It is unlike all values of the column and
    /// those of other rows, so a long value that repeats counts as several.
    pub(crate) fn sample_value<'s>(
        &self,
        schema: &'s TableSchema,
        col_idx: usize,
        slot: usize,
    ) -> Result<Cow<'s, Value>> {
        let long = |page: PageId| Ok(Cow::Owned(Value::UInt64(page.0.into())));
        let col = &schema.columns[col_idx];
        if col_idx >= self.num_columns() {
            // The rows from before `ADD COLUMN` share the default. One number stands for it in all of
            // them if it is as long as the values on overflow pages.
            return match &col.default {
                Some(default) if varlen_bytes(default) > overflow_threshold(self.buf.len()) => {
                    long(PageId::NONE)
                }
                Some(default) => Ok(Cow::Borrowed(default)),
                None => Ok(Cow::Owned(Value::Null)),
            };
        }
        if col.data_type.is_varlen() && !self.is_null(col_idx, slot) {
            let stored = self.try_var_slots(col_idx)?[slot];
            if stored.kind() == VarKind::Overflow {
                return long(stored.overflow_page());
            }
        }
        self.read_value(schema, col_idx, slot, &NoOverflowReader)
            .map(Cow::Owned)
    }

    /// Bytes that those projected values at `slot` need that are not in this leaf: values on overflow
    /// pages, and defaults of columns added later. Reads only the lengths.
    pub(crate) fn bytes_elsewhere(
        &self,
        schema: &TableSchema,
        slot: usize,
        projection: Option<&[usize]>,
    ) -> Result<usize> {
        if self.overflow_ref_count() == 0 && self.num_columns() >= schema.columns.len() {
            return Ok(0);
        }
        let column = |c: usize| {
            let col = &schema.columns[c];
            if !col.data_type.is_varlen() {
                return Ok(0);
            }
            if c >= self.num_columns() {
                let len = col.default.as_ref().map_or(0, varlen_bytes);
                return Ok(arrow_payload_bytes(col.data_type, len));
            }
            if self.is_null(c, slot) {
                return Ok(0);
            }
            let stored = self.try_var_slots(c)?[slot];
            Ok(match stored.kind() {
                VarKind::Overflow => arrow_payload_bytes(col.data_type, stored.len()),
                VarKind::Inline | VarKind::Heap => 0,
            })
        };
        let add = |sum: usize, bytes: Result<usize>| Ok(sum.saturating_add(bytes?));
        match projection {
            Some(columns) => columns.iter().map(|&c| column(c)).try_fold(0, add),
            None => (0..schema.columns.len()).map(column).try_fold(0, add),
        }
    }

    /// Project this PAX leaf page **zero-copy** into an Apache Arrow `RecordBatch` of length
    /// `slot_capacity` backed directly by `page_buf`.
    ///
    /// Every primitive column, 1-bit `Bool` column, Arrow validity bitmap, `_row_id`, and
    /// `StringView`/`BinaryView` column without an overflow reference shares `page_buf`
    /// with zero heap copies.
    pub fn to_arrow_record_batch(
        &self,
        page_buf: &Buffer,
        schema: &TableSchema,
        projection: Option<&[usize]>,
        include_row_id: bool,
        overflow: &dyn OverflowReader,
    ) -> Result<RecordBatch> {
        self.to_arrow_record_batch_selected(
            page_buf,
            schema,
            projection,
            include_row_id,
            overflow,
            |_| true,
        )
    }

    /// Project slots at their original offsets for Arrow filter/take. Unselected overflow
    /// slots have empty views and must be discarded by the caller's selection.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn to_arrow_record_batch_selected(
        &self,
        page_buf: &Buffer,
        schema: &TableSchema,
        projection: Option<&[usize]>,
        include_row_id: bool,
        overflow: &dyn OverflowReader,
        selected: impl Fn(usize) -> bool,
    ) -> Result<RecordBatch> {
        if page_buf.as_slice().as_ptr() != self.buf.as_ptr() || page_buf.len() != self.buf.len() {
            return Err(Error::InvalidConfig(
                "Arrow projection requires the buffer used to open the leaf".into(),
            ));
        }
        if projection.is_some_and(|cols| cols.iter().any(|&col| col >= schema.columns.len())) {
            return Err(Error::InvalidSchema(
                "projection column is out of bounds".into(),
            ));
        }
        // The Arrow slices below are cut straight out of `page_buf` at the directory's
        // `value_offset`s with schema-derived lengths, and `Buffer::slice_with_length` panics
        // when they do not fit. Check the whole column directory against the schema up front so
        // an under-sized extent is reported as `CorruptPage` instead (F-042).
        self.validate_for_schema(schema)?;
        let cap = self.slot_capacity();
        let arrow_schema = schema.to_arrow_schema(projection, include_row_id);
        let mut arrays: Vec<ArrayRef> = Vec::with_capacity(arrow_schema.fields().len());

        if include_row_id {
            let sliced = page_buf.slice_with_length(self.row_ids_offset(), cap * 8);
            let scalar = ScalarBuffer::<u64>::new(sliced, 0, cap);
            arrays.push(Arc::new(UInt64Array::new(scalar, None)));
        }

        let col_indices: Vec<usize> = match projection {
            Some(p) => p.to_vec(),
            None => (0..schema.columns.len()).collect(),
        };

        let page_cols = self.num_columns();
        let dir = self.col_dir();
        let bm_byte_len = self.bitmap_words() * 8;
        let has_overflows = self.overflow_ref_count() > 0;

        for c in col_indices {
            let col = &schema.columns[c];
            if c >= page_cols {
                // Trailing column added via ALTER TABLE ADD COLUMN: synthesize default array.
                arrays.push(build_constant_arrow_array(col, cap)?);
                continue;
            }

            let entry = dir[c];
            let val_off = entry.value_offset as usize;
            let nulls = if entry.validity_bitmap_offset != 0 {
                let bm_slice =
                    page_buf.slice_with_length(entry.validity_bitmap_offset as usize, bm_byte_len);
                Some(NullBuffer::new(BooleanBuffer::new(bm_slice, 0, cap)))
            } else {
                None
            };

            let array: ArrayRef = match col.data_type {
                DataType::Bool => {
                    let sliced = page_buf.slice_with_length(val_off, bm_byte_len);
                    let bb = BooleanBuffer::new(sliced, 0, cap);
                    Arc::new(BooleanArray::new(bb, nulls))
                }
                DataType::Int32 => {
                    let sliced = page_buf.slice_with_length(val_off, cap * 4);
                    Arc::new(Int32Array::new(
                        ScalarBuffer::<i32>::new(sliced, 0, cap),
                        nulls,
                    ))
                }
                DataType::Int64 => {
                    let sliced = page_buf.slice_with_length(val_off, cap * 8);
                    Arc::new(Int64Array::new(
                        ScalarBuffer::<i64>::new(sliced, 0, cap),
                        nulls,
                    ))
                }
                DataType::UInt64 => {
                    let sliced = page_buf.slice_with_length(val_off, cap * 8);
                    Arc::new(UInt64Array::new(
                        ScalarBuffer::<u64>::new(sliced, 0, cap),
                        nulls,
                    ))
                }
                DataType::Float32 => {
                    let sliced = page_buf.slice_with_length(val_off, cap * 4);
                    Arc::new(Float32Array::new(
                        ScalarBuffer::<f32>::new(sliced, 0, cap),
                        nulls,
                    ))
                }
                DataType::Float64 => {
                    let sliced = page_buf.slice_with_length(val_off, cap * 8);
                    Arc::new(Float64Array::new(
                        ScalarBuffer::<f64>::new(sliced, 0, cap),
                        nulls,
                    ))
                }
                DataType::Timestamp => {
                    let sliced = page_buf.slice_with_length(val_off, cap * 8);
                    Arc::new(TimestampMicrosecondArray::new(
                        ScalarBuffer::<i64>::new(sliced, 0, cap),
                        nulls,
                    ))
                }
                DataType::VarChar | DataType::VarBytes => {
                    let raw_slots = self.var_slots(c);
                    // The page counts overflow references over all its columns, so ask this
                    // column's own descriptors before rebuilding its views.
                    let has_overflow = has_overflows
                        && raw_slots.iter().enumerate().any(|(slot, vs)| {
                            vs.kind() == VarKind::Overflow && !self.is_null(c, slot)
                        });
                    let (views, buffers) = if !has_overflow {
                        // 100% zero-copy path: views slice directly into page_buf, buffers[0] == page_buf!
                        let sliced = page_buf.slice_with_length(val_off, cap * 16);
                        let views = ScalarBuffer::<u128>::new(sliced, 0, cap);
                        let buffers: Arc<[Buffer]> = Arc::from([page_buf.clone()]);
                        (views, buffers)
                    } else {
                        // Resolve any overflow slots into buffers[1..], keeping inline/heap zero-copy in buffers[0].
                        let mut views_vec = Vec::with_capacity(cap);
                        let mut bufs: Vec<Buffer> = vec![page_buf.clone()];
                        for (slot, &vs) in raw_slots.iter().enumerate() {
                            if !self.is_null(c, slot) && vs.kind() == VarKind::Overflow {
                                if selected(slot) {
                                    let data =
                                        overflow.read_overflow(vs.overflow_page(), vs.len())?;
                                    #[cfg(test)]
                                    crate::exec::profile::observe(|p| {
                                        p.overflow_reads += 1;
                                        *p.bytes.entry("overflow").or_default() += data.len();
                                    });
                                    let buf_idx = bufs.len() as u32;
                                    bufs.push(Buffer::from_vec(data));
                                    views_vec.push(vs.with_buffer_index(buf_idx, 0).as_u128());
                                } else {
                                    views_vec.push(0);
                                }
                            } else {
                                views_vec.push(vs.as_u128());
                            }
                        }
                        (ScalarBuffer::<u128>::from(views_vec), Arc::from(bufs))
                    };

                    if col.data_type == DataType::VarChar {
                        Arc::new(StringViewArray::try_new(views, buffers, nulls)?)
                    } else {
                        Arc::new(BinaryViewArray::try_new(views, buffers, nulls)?)
                    }
                }
                DataType::List { elem, depth } => {
                    let mut values = Vec::with_capacity(cap);
                    for slot in 0..cap {
                        values.push(if self.is_occupied(slot) && selected(slot) {
                            self.read_value(schema, c, slot, overflow)?
                        } else if col.nullable {
                            Value::Null
                        } else {
                            Value::List {
                                elem,
                                depth,
                                values: Vec::new(),
                            }
                        });
                    }
                    crate::exec::batch::values_to_arrow_array(&values, col.data_type)?
                }
            };

            arrays.push(array);
        }

        let options = arrow_array::RecordBatchOptions::new().with_row_count(Some(cap));
        Ok(RecordBatch::try_new_with_options(
            arrow_schema,
            arrays,
            &options,
        )?)
    }

    /// Return the largest leading prefix count `1 <= k <= selection.len().min(max_rows)` whose
    /// projected row bytes fit within `max_bytes` (or `1` if the very first row exceeds
    /// `max_bytes`). Reads `VarSlot` lengths directly from the page buffer without touching
    /// overflow pages (`F-014`).
    pub(crate) fn chunk_selection_by_bytes(
        &self,
        schema: &TableSchema,
        projection: Option<&[usize]>,
        include_row_id: bool,
        selection: &[u16],
        max_rows: usize,
        max_bytes: usize,
    ) -> Result<usize> {
        if selection.is_empty() {
            return Ok(0);
        }
        if projection.is_some_and(|cols| cols.iter().any(|&col| col >= schema.columns.len())) {
            return Err(Error::InvalidSchema(
                "projection column is out of bounds".into(),
            ));
        }
        self.validate_for_schema(schema)?;
        let max_rows = max_rows.max(1).min(selection.len());
        let page_cols = self.num_columns();

        let mut fixed_per_row = if include_row_id { 8usize } else { 0usize };
        let mut var_cols: Vec<usize> = Vec::new();
        let col_iter = match projection {
            Some(cols) => cols.to_vec(),
            None => (0..schema.columns.len()).collect(),
        };
        for c in col_iter {
            let col = &schema.columns[c];
            if c >= page_cols {
                fixed_per_row = fixed_per_row.saturating_add(match col.data_type {
                    DataType::Bool => 1,
                    DataType::Int32 | DataType::Float32 => 4,
                    DataType::Int64
                    | DataType::UInt64
                    | DataType::Float64
                    | DataType::Timestamp => 8,
                    DataType::VarChar | DataType::VarBytes | DataType::List { .. } => {
                        let extra = match col.default.as_ref() {
                            Some(Value::VarChar(s)) if s.len() > 12 => s.len(),
                            Some(Value::VarBytes(b)) if b.len() > 12 => b.len(),
                            Some(v @ Value::List { .. }) => crate::types::value_heap_bytes(v),
                            _ => 0,
                        };
                        16usize.saturating_add(extra)
                    }
                });
                continue;
            }
            match col.data_type {
                DataType::Bool => fixed_per_row = fixed_per_row.saturating_add(1),
                DataType::Int32 | DataType::Float32 => {
                    fixed_per_row = fixed_per_row.saturating_add(4);
                }
                DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::Timestamp => {
                    fixed_per_row = fixed_per_row.saturating_add(8);
                }
                DataType::VarChar | DataType::VarBytes | DataType::List { .. } => {
                    fixed_per_row = fixed_per_row.saturating_add(16);
                    var_cols.push(c);
                }
            }
        }

        if var_cols.is_empty() {
            let row_w = fixed_per_row.max(1);
            return Ok((max_bytes / row_w).clamp(1, max_rows));
        }

        let mut acc = 0usize;
        let mut count = 0usize;
        while count < max_rows {
            let slot = usize::from(selection[count]);
            let mut row_bytes = fixed_per_row;
            for &c in &var_cols {
                if !self.is_null(c, slot) {
                    let len = self.var_slots(c)[slot].len();
                    let payload = arrow_payload_bytes(schema.columns[c].data_type, len);
                    row_bytes = row_bytes.saturating_add(payload);
                }
            }
            if count > 0 && acc.saturating_add(row_bytes) > max_bytes {
                break;
            }
            acc = acc.saturating_add(row_bytes);
            count += 1;
        }
        Ok(count.max(1))
    }

    /// Whether all occupied slots still fit in one page once they have all columns of `schema`.
    pub fn fits_schema(&self, schema: &TableSchema, default_avg_varlen: u32) -> Result<bool> {
        self.validate_for_schema(schema)?;
        let slots = collect_occupied_slots(self);
        Ok(fitting_layout(self, &slots, schema, default_avg_varlen, None)?.is_some())
    }

    /// Whether the leaf lacks a column of `schema` whose default needs overflow pages.
    pub(crate) fn lacks_long_default(&self, schema: &TableSchema) -> bool {
        let added = schema.columns.get(self.num_columns()..).unwrap_or_default();
        let longest = longest_default_in_leaf(self.buf.len(), schema, added);
        (added.iter().filter_map(|column| column.default.as_ref()))
            .any(|default| varlen_bytes(default) > longest)
    }

    /// Whether a split would not help, because the leaf has less than two rows, and another layout
    /// makes room for `incoming`. A layout that fits short rows has little room for values.
    pub(crate) fn needs_layout_for(
        &self,
        schema: &TableSchema,
        default_avg_varlen: u32,
        incoming: IncomingRow,
    ) -> Result<bool> {
        self.validate_for_schema(schema)?;
        let slots = collect_occupied_slots(self);
        Ok(!has_several_rows(self, &slots)
            && fitting_layout(self, &slots, schema, default_avg_varlen, Some(incoming))?.is_some())
    }

    /// Rebuild this page into a compacted Arrow-backed `PageBuf`, upgrading to the latest `schema`
    /// and optionally adapting `slot_capacity` `N` to observed varlen density.
    ///
    /// If the rows do not fit with the columns added since, the page keeps the columns it has.
    /// Splitting it makes room for them. It also keeps them if a default of the others needs
    /// overflow pages: each row would get its own, and nobody writes a row here.
    pub fn build_compacted(
        &self,
        schema: &TableSchema,
        default_avg_varlen: u32,
        adaptive_resize: bool,
        lsn: Lsn,
    ) -> Result<PageBuf> {
        let mut overflow = NoOverflowWriter;
        self.build_compacted_for(
            schema,
            default_avg_varlen,
            adaptive_resize,
            None,
            &mut overflow,
            lsn,
        )
    }

    /// [`Self::build_compacted`] with room for `incoming`, if that is possible. `overflow` gets
    /// the long defaults of columns added since.
    pub fn build_compacted_for(
        &self,
        schema: &TableSchema,
        default_avg_varlen: u32,
        adaptive_resize: bool,
        incoming: Option<IncomingRow>,
        overflow: &mut dyn OverflowWriter,
        lsn: Lsn,
    ) -> Result<PageBuf> {
        let r = self;
        // Everything below reads this page's columns with `schema`'s element widths through the
        // infallible accessors (`observed_avg_varlen_per_col`, `slot_heap_bytes`,
        // `copy_slot_between_leaves`), so the schema-dependent extent check has to happen here,
        // once, before any of them runs (F-042).
        r.validate_for_schema(schema)?;
        let page_size = self.buf.len();
        let live_slots = collect_occupied_slots(r);

        let budget = if adaptive_resize {
            r.observed_avg_varlen_per_col(schema)
                .unwrap_or(default_avg_varlen)
        } else {
            default_avg_varlen
        };

        let (schema, layout) = rebuild_layout(r, &live_slots, schema, budget, incoming)?;
        let schema = schema.as_ref();

        let mut new_buf = PageBuf::new(page_size);
        new_buf.with_mut(|b| -> Result<()> {
            let mut dst = PaxLeafMut::init(
                b,
                r.page_id(),
                schema,
                &layout,
                r.prev_leaf(),
                r.next_leaf(),
                r.min_key(),
                r.max_key(),
                lsn,
            );
            dst.bump_max_commit_ts(r.max_commit_ts());
            for (dst_slot, &src_slot) in live_slots.iter().enumerate() {
                copy_slot_between_leaves(
                    r,
                    src_slot as usize,
                    &mut dst,
                    dst_slot,
                    schema,
                    overflow,
                )?;
            }
            stamp_page_checksum(b);
            Ok(())
        })?;
        Ok(new_buf)
    }

    /// Split this leaf page into two compacted Arrow-native PAX leaf pages.
    ///
    /// Like [`Self::build_compacted`], a half that has no room for the columns added since keeps
    /// the columns of this page. It has to be split again before it can take a row.
    ///
    /// The half for `incoming` has room for it if that is possible. It may have no other row.
    /// `overflow` gets the long defaults of columns added since.
    pub fn split(
        &self,
        schema: &TableSchema,
        right_page_id: PageId,
        default_avg_varlen: u32,
        incoming: IncomingRow,
        overflow: &mut dyn OverflowWriter,
        lsn: Lsn,
    ) -> Result<(RowId, PageBuf, PageBuf)> {
        let r = self;
        // Same reason as `build_compacted`: the halves are filled through the infallible
        // accessors, so validate the column extents against `schema` first (F-042).
        r.validate_for_schema(schema)?;
        let page_size = self.buf.len();

        let mut by_row_id: BTreeMap<RowId, Vec<u16>> = BTreeMap::new();
        for slot in collect_occupied_slots(r) {
            let rid = RowId(r.row_ids()[slot as usize]);
            by_row_id.entry(rid).or_default().push(slot);
        }

        let groups: Vec<(RowId, Vec<u16>)> = by_row_id.into_iter().collect();
        let (Some(&(first_key, _)), Some(&(last_key, _))) = (groups.first(), groups.last()) else {
            return Err(Error::PageFull {
                page_id: r.page_id(),
            });
        };
        if first_key == last_key && incoming.row_id == last_key {
            return Err(Error::PageVersionChainFull {
                page_id: r.page_id(),
                row_id: last_key.0,
            });
        }

        let split_idx = if incoming.row_id > last_key && groups.len() < 4 {
            // Few rows fill the page, and it stays full if further rows come in order.
            groups.len()
        } else if groups.len() < 2 {
            0
        } else if incoming.row_id >= last_key && groups.len() >= 4 {
            ((groups.len() * 4) / 5).clamp(1, groups.len() - 1)
        } else {
            let weights: Vec<usize> = groups
                .iter()
                .map(|(_, slots)| {
                    slots
                        .iter()
                        .map(|&s| 64 + slot_heap_bytes(r, s as usize, schema))
                        .sum()
                })
                .collect();
            let total_weight: usize = weights.iter().sum();
            let target = total_weight / 2;
            let mut acc = 0usize;
            let mut chosen = groups.len() / 2;
            for (i, &w) in weights.iter().enumerate() {
                acc += w;
                if acc >= target && i + 1 < groups.len() {
                    chosen = (i + 1).clamp(1, groups.len() - 1);
                    break;
                }
            }
            chosen
        };

        let split_key = (groups.get(split_idx)).map_or(incoming.row_id, |(row_id, _)| *row_id);
        let goes_left = incoming.row_id < split_key;
        let left_slots: Vec<u16> = groups[..split_idx]
            .iter()
            .flat_map(|(_, s)| s.iter().copied())
            .collect();
        let right_slots: Vec<u16> = groups[split_idx..]
            .iter()
            .flat_map(|(_, s)| s.iter().copied())
            .collect();

        let budget = r
            .observed_avg_varlen_per_col(schema)
            .unwrap_or(default_avg_varlen);

        let left_buf = build_split_half(
            r,
            &left_slots,
            schema,
            r.page_id(),
            r.prev_leaf(),
            right_page_id,
            r.min_key(),
            split_key,
            goes_left.then_some(incoming),
            budget,
            overflow,
            lsn,
            page_size,
        )?;
        let right_buf = build_split_half(
            r,
            &right_slots,
            schema,
            right_page_id,
            r.page_id(),
            r.next_leaf(),
            split_key,
            r.max_key(),
            (!goes_left).then_some(incoming),
            budget,
            overflow,
            lsn,
            page_size,
        )?;

        Ok((split_key, left_buf, right_buf))
    }

    /// Compute average in-page heap bytes per occupied slot per varlen column (for adaptive `N`).
    pub fn observed_avg_varlen_per_col(&self, schema: &TableSchema) -> Option<u32> {
        let occ_cnt = self.occupied_count();
        let page_cols = self.num_columns();
        let vc = schema
            .columns
            .iter()
            .take(page_cols)
            .filter(|c| c.data_type.is_varlen())
            .count();
        if occ_cnt == 0 || vc == 0 {
            return None;
        }
        let mut total_heap_bytes: usize = 0;
        let occ = self.occupancy_bitmap();
        let cap = self.slot_capacity();
        for (c, col) in schema.columns.iter().enumerate().take(page_cols) {
            if !col.data_type.is_varlen() {
                continue;
            }
            // Checked: a direct call on a page that has not been validated against `schema`
            // must not assert. `None` here means "no usable observation", which the only
            // caller (`build_compacted`, which validates first) folds into its default budget.
            let slots = self.try_var_slots(c).ok()?;
            for (word_idx, &w) in occ.iter().enumerate() {
                let mut word = w;
                let base = word_idx * 64;
                while word != 0 {
                    let slot = base + word.trailing_zeros() as usize;
                    if slot < cap && !self.is_null(c, slot) && slots[slot].kind() == VarKind::Heap {
                        total_heap_bytes += slots[slot].len();
                    }
                    word &= word - 1;
                }
            }
        }
        let avg = total_heap_bytes / (occ_cnt * vc);
        Some((avg.clamp(4, 512)) as u32)
    }
}

fn build_constant_arrow_array(col: &ColumnDef, len: usize) -> Result<ArrayRef> {
    let val = col.default.as_ref().unwrap_or(&Value::Null);
    if matches!(val, Value::Null) {
        return Ok(arrow_array::new_null_array(
            &col.data_type.to_arrow_type(),
            len,
        ));
    }
    let arr: ArrayRef = match (col.data_type, val) {
        (DataType::Bool, Value::Bool(v)) => Arc::new(BooleanArray::from(vec![*v; len])),
        (DataType::Int32, Value::Int32(v)) => Arc::new(Int32Array::from_value(*v, len)),
        (DataType::Int64, Value::Int64(v)) => Arc::new(Int64Array::from_value(*v, len)),
        (DataType::UInt64, Value::UInt64(v)) => Arc::new(UInt64Array::from_value(*v, len)),
        (DataType::Float32, Value::Float32(v)) => Arc::new(Float32Array::from_value(*v, len)),
        (DataType::Float64, Value::Float64(v)) => Arc::new(Float64Array::from_value(*v, len)),
        (DataType::Timestamp, Value::Timestamp(v)) => {
            Arc::new(TimestampMicrosecondArray::from_value(*v, len))
        }
        (DataType::VarChar, Value::VarChar(s)) => Arc::new(StringViewArray::from_iter_values(
            std::iter::repeat_n(s.as_str(), len),
        )),
        (DataType::VarBytes, Value::VarBytes(b)) => Arc::new(BinaryViewArray::from_iter_values(
            std::iter::repeat_n(b.as_slice(), len),
        )),
        (DataType::List { .. }, Value::List { .. }) => {
            crate::exec::batch::values_to_arrow_array(&vec![val.clone(); len], col.data_type)?
        }
        _ => arrow_array::new_null_array(&col.data_type.to_arrow_type(), len),
    };
    Ok(arr)
}

/// Mutable view over an Arrow-native `PaxLeaf` page buffer.
pub struct PaxLeafMut<'a> {
    buf: &'a mut [u8],
}

impl<'a> PaxLeafMut<'a> {
    /// Format a blank `PaxLeaf` page according to `layout`.
    #[allow(clippy::too_many_arguments)]
    pub fn init(
        buf: &'a mut [u8],
        page_id: PageId,
        schema: &TableSchema,
        layout: &PaxLayout,
        prev_leaf: PageId,
        next_leaf: PageId,
        min_key: RowId,
        max_key: RowId,
        lsn: Lsn,
    ) -> Self {
        assert_eq!(buf.len(), layout.page_size);
        buf.fill(0);
        PageHeader {
            page_type: PageType::PaxLeaf,
            flags: 0,
            checksum: 0,
            page_id,
            table_id: schema.table_id,
            lsn,
            schema_version: schema.version,
        }
        .write_to(buf);

        buf[32..36].copy_from_slice(&prev_leaf.0.to_le_bytes());
        buf[36..40].copy_from_slice(&next_leaf.0.to_le_bytes());
        buf[40..48].copy_from_slice(&min_key.0.to_le_bytes());
        buf[48..56].copy_from_slice(&max_key.0.to_le_bytes());
        buf[56..58].copy_from_slice(&(layout.slot_capacity as u16).to_le_bytes());
        buf[58..60].copy_from_slice(&0u16.to_le_bytes()); // occupied_count
        buf[60..62].copy_from_slice(&(layout.num_columns as u16).to_le_bytes());
        buf[62..64].copy_from_slice(&0u16.to_le_bytes()); // overflow_ref_count
        buf[64..68].copy_from_slice(&(layout.heap_lower as u32).to_le_bytes());
        buf[68..72].copy_from_slice(&(layout.page_size as u32).to_le_bytes()); // heap_upper
        buf[72..76].copy_from_slice(&0u32.to_le_bytes()); // heap_dead_bytes
        buf[76..80].copy_from_slice(&0u32.to_le_bytes()); // active_delete_cnt
        buf[80..88].copy_from_slice(&0u64.to_le_bytes()); // max_commit_ts

        let dir = aligned_slice_mut::<ColumnDirEntry>(buf, layout.col_dir_off, layout.num_columns);
        dir.copy_from_slice(&layout.col_dir);

        Self { buf }
    }

    pub fn open(buf: &'a mut [u8]) -> Result<Self> {
        PaxLeafRef::new(buf)?;
        Ok(Self { buf })
    }

    #[inline]
    pub fn as_ref(&self) -> PaxLeafRef<'_> {
        PaxLeafRef { buf: self.buf }
    }

    #[inline]
    pub fn set_lsn(&mut self, lsn: Lsn) {
        PageHeader::write_lsn(self.buf, lsn);
    }

    #[inline]
    pub fn set_prev_leaf(&mut self, prev: PageId) {
        self.buf[32..36].copy_from_slice(&prev.0.to_le_bytes());
    }

    #[inline]
    pub fn set_next_leaf(&mut self, next: PageId) {
        self.buf[36..40].copy_from_slice(&next.0.to_le_bytes());
    }

    #[inline]
    pub fn set_min_key(&mut self, key: RowId) {
        self.buf[40..48].copy_from_slice(&key.0.to_le_bytes());
    }

    #[inline]
    pub fn set_max_key(&mut self, key: RowId) {
        self.buf[48..56].copy_from_slice(&key.0.to_le_bytes());
    }

    #[inline]
    fn set_occupied_count(&mut self, count: usize) {
        self.buf[58..60].copy_from_slice(&(count as u16).to_le_bytes());
    }

    #[inline]
    fn set_overflow_ref_count(&mut self, count: u16) {
        self.buf[62..64].copy_from_slice(&count.to_le_bytes());
    }

    #[inline]
    fn set_heap_upper(&mut self, upper: usize) {
        self.buf[68..72].copy_from_slice(&(upper as u32).to_le_bytes());
    }

    #[inline]
    fn set_heap_dead_bytes(&mut self, dead: usize) {
        self.buf[72..76].copy_from_slice(&(dead as u32).to_le_bytes());
    }

    #[inline]
    fn set_active_delete_count(&mut self, cnt: u32) {
        self.buf[76..80].copy_from_slice(&cnt.to_le_bytes());
    }

    #[inline]
    pub fn bump_max_commit_ts(&mut self, ts: u64) {
        let cur = self.as_ref().max_commit_ts();
        if ts > cur {
            self.buf[80..88].copy_from_slice(&ts.to_le_bytes());
        }
    }

    /// Explicitly set the page's `max_commit_ts` upper bound (used when tightening during
    /// compaction after verifying all surviving slots are committed and hinted).
    #[inline]
    pub fn set_max_commit_ts(&mut self, ts: u64) {
        self.buf[80..88].copy_from_slice(&ts.to_le_bytes());
    }

    fn occupancy_bitmap_mut(&mut self) -> &mut [u64] {
        let off = self.as_ref().bitmaps_start();
        let words = self.as_ref().bitmap_words();
        aligned_slice_mut(self.buf, off, words)
    }

    fn xmin_hint_bitmap_mut(&mut self) -> &mut [u64] {
        let words = self.as_ref().bitmap_words();
        aligned_slice_mut(self.buf, PAX_XMIN_HINT_OFFSET, words)
    }

    fn xmax_hint_bitmap_mut(&mut self) -> &mut [u64] {
        let stride = self.as_ref().bitmap_stride();
        let off = self.as_ref().bitmaps_start() + stride;
        let words = self.as_ref().bitmap_words();
        aligned_slice_mut(self.buf, off, words)
    }

    fn validity_bitmap_mut(&mut self, col_idx: usize) -> Option<&mut [u64]> {
        let off = self.as_ref().col_dir().get(col_idx)?.validity_bitmap_offset as usize;
        if off == 0 {
            None
        } else {
            let words = self.as_ref().bitmap_words();
            Some(aligned_slice_mut(self.buf, off, words))
        }
    }

    fn row_ids_mut(&mut self) -> &mut [u64] {
        let off = self.as_ref().row_ids_offset();
        let cap = self.as_ref().slot_capacity();
        aligned_slice_mut(self.buf, off, cap)
    }

    fn xmins_mut(&mut self) -> &mut [u64] {
        let off = self.as_ref().system_arrays_start() + self.as_ref().sys_array_stride();
        let cap = self.as_ref().slot_capacity();
        aligned_slice_mut(self.buf, off, cap)
    }

    fn xmaxs_mut(&mut self) -> &mut [u64] {
        let off = self.as_ref().system_arrays_start() + 2 * self.as_ref().sys_array_stride();
        let cap = self.as_ref().slot_capacity();
        aligned_slice_mut(self.buf, off, cap)
    }

    fn col_slice_mut<T: Pod>(&mut self, col_idx: usize) -> &mut [T] {
        let off = self.as_ref().col_dir()[col_idx].value_offset as usize;
        let cap = self.as_ref().slot_capacity();
        aligned_slice_mut(self.buf, off, cap)
    }

    fn bool_col_bitmap_mut(&mut self, col_idx: usize) -> &mut [u64] {
        let off = self.as_ref().col_dir()[col_idx].value_offset as usize;
        let words = self.as_ref().bitmap_words();
        aligned_slice_mut(self.buf, off, words)
    }

    /// Find the first unoccupied slot index in `0..slot_capacity`.
    pub fn find_free_slot(&self) -> Option<u16> {
        let r = self.as_ref();
        let cap = r.slot_capacity();
        if r.occupied_count() >= cap {
            return None;
        }
        let occ = r.occupancy_bitmap();
        for (word_idx, &word) in occ.iter().enumerate() {
            let free_bits = !word;
            if free_bits != 0 {
                let slot = word_idx * 64 + free_bits.trailing_zeros() as usize;
                if slot < cap {
                    return Some(slot as u16);
                }
            }
        }
        None
    }

    /// Calculate how many local in-page heap bytes `values` require (excluding ≤ 12B inline & overflow).
    pub fn required_heap_bytes(&self, schema: &TableSchema, values: &[Value]) -> usize {
        IncomingRow::new(self.buf.len(), schema, RowId(0), values).heap_bytes
    }

    /// Check if inserting `values` fits in this page right now (free slot + heap space + current schema).
    pub fn can_fit_row(&self, schema: &TableSchema, values: &[Value]) -> bool {
        let r = self.as_ref();
        if r.num_columns() < schema.columns.len() {
            return false;
        }
        if r.occupied_count() >= r.slot_capacity() {
            return false;
        }
        r.free_heap_bytes() >= self.required_heap_bytes(schema, values)
    }

    /// Allocate a free slot and insert a row version with `(row_id, xmin, xmax=0)`.
    pub fn insert_row(
        &mut self,
        schema: &TableSchema,
        row_id: RowId,
        xmin: TxnId,
        values: &[Value],
        overflow: &mut dyn OverflowWriter,
    ) -> Result<u16> {
        let slot = match self.find_free_slot() {
            Some(s) => s,
            None => {
                return Err(Error::PageFull {
                    page_id: self.as_ref().page_id(),
                });
            }
        };
        self.insert_row_at_slot(schema, slot, row_id, xmin, TxnId::NONE, values, overflow)?;
        Ok(slot)
    }

    /// Insert a row at an explicit `slot` (used by normal insert and WAL redo).
    #[allow(clippy::too_many_arguments)]
    pub fn insert_row_at_slot(
        &mut self,
        schema: &TableSchema,
        slot: u16,
        row_id: RowId,
        xmin: TxnId,
        xmax: TxnId,
        values: &[Value],
        overflow: &mut dyn OverflowWriter,
    ) -> Result<()> {
        let slot_usize = slot as usize;
        let r = self.as_ref();
        // `write_column_value` writes through the infallible `col_slice_mut::<T>` accessors, so
        // the page's column extents must be known wide enough for `schema` first (F-042). This
        // is the WAL-redo entry point for `InsertSlot`.
        r.validate_for_schema(schema)?;
        if r.num_columns() < schema.columns.len() {
            return Err(Error::PageFull {
                page_id: r.page_id(),
            });
        }
        if slot_usize >= r.slot_capacity() {
            return Err(Error::PageFull {
                page_id: r.page_id(),
            });
        }
        let longest = if overflow.is_available() {
            longest_in_leaf(self.buf.len(), schema, values)
        } else {
            overflow_threshold(self.buf.len())
        };
        let needed_heap: usize = values.iter().map(|v| value_heap_bytes(v, longest)).sum();
        if r.free_heap_bytes() < needed_heap {
            return Err(Error::PageFull {
                page_id: r.page_id(),
            });
        }

        let was_occupied = self.as_ref().is_occupied(slot_usize);
        let old_xmax_nonzero = was_occupied && self.as_ref().xmaxs()[slot_usize] != 0;

        let heap_upper = r.heap_upper();
        let overflow_count = r.overflow_ref_count();
        for (c, (col, val)) in schema.columns.iter().zip(values.iter()).enumerate() {
            if let Err(err) =
                self.write_column_value(c, col, slot_usize, val, was_occupied, longest, overflow)
            {
                // A later overflow column can hit the file limit after earlier columns
                // have allocated chains. An unoccupied slot is invisible to row undo.
                if !was_occupied {
                    self.set_heap_upper(heap_upper);
                    self.set_overflow_ref_count(overflow_count);
                    for (i, column) in schema.columns[..=c].iter().enumerate() {
                        if column.data_type.is_varlen() {
                            let slot = &mut self.col_slice_mut::<VarSlot>(i)[slot_usize];
                            let old = std::mem::replace(slot, VarSlot::EMPTY);
                            if i < c && old.kind() == VarKind::Overflow {
                                overflow.discard_overflow(old.overflow_page())?;
                            }
                        }
                        if let Some(bm) = self.validity_bitmap_mut(i) {
                            bitmap_clear(bm, slot_usize);
                        }
                    }
                }
                return Err(err);
            }
        }

        self.row_ids_mut()[slot_usize] = row_id.0;
        self.xmins_mut()[slot_usize] = xmin.0;
        self.xmaxs_mut()[slot_usize] = xmax.0;
        bitmap_clear(self.xmin_hint_bitmap_mut(), slot_usize);
        bitmap_clear(self.xmax_hint_bitmap_mut(), slot_usize);

        if !was_occupied {
            bitmap_set(self.occupancy_bitmap_mut(), slot_usize);
            let cnt = self.as_ref().occupied_count() + 1;
            self.set_occupied_count(cnt);
        }
        if !old_xmax_nonzero && !xmax.is_none() {
            let dc = self.as_ref().active_delete_count() + 1;
            self.set_active_delete_count(dc);
        } else if old_xmax_nonzero && xmax.is_none() {
            let dc = self.as_ref().active_delete_count().saturating_sub(1);
            self.set_active_delete_count(dc);
        }
        Ok(())
    }

    /// Update selected columns in place (for same-txn updates or WAL undo restore).
    pub fn update_in_place(
        &mut self,
        schema: &TableSchema,
        slot: u16,
        updates: &[(usize, Value)],
        overflow: &mut dyn OverflowWriter,
    ) -> Result<()> {
        let slot_usize = slot as usize;
        let r = self.as_ref();
        // As in `insert_row_at_slot`: the writes below are infallible accessors (F-042). This is
        // the WAL-redo entry point for `UpdateColumns`.
        r.validate_for_schema(schema)?;
        if r.num_columns() < schema.columns.len() {
            return Err(Error::PageFull {
                page_id: r.page_id(),
            });
        }
        let ovf = overflow_threshold(self.buf.len());
        let mut needed_heap = 0usize;
        for &(col_idx, ref val) in updates {
            let col = &schema.columns[col_idx];
            if col.data_type.is_varlen() {
                let len = match val {
                    Value::VarChar(s) => s.len(),
                    Value::VarBytes(b) => b.len(),
                    Value::List { values, .. } => super::list::packed_len(values),
                    _ => 0,
                };
                if len > INLINE_MAX_LEN && len <= ovf {
                    needed_heap += len;
                }
            }
        }
        if r.free_heap_bytes() < needed_heap {
            return Err(Error::PageFull {
                page_id: r.page_id(),
            });
        }

        for &(col_idx, ref val) in updates {
            let col = &schema.columns[col_idx];
            self.write_column_value(col_idx, col, slot_usize, val, true, ovf, overflow)?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn write_column_value(
        &mut self,
        col_idx: usize,
        col: &ColumnDef,
        slot: usize,
        val: &Value,
        was_occupied: bool,
        longest_in_leaf: usize,
        overflow: &mut dyn OverflowWriter,
    ) -> Result<()> {
        // Account for old varlen heap/overflow reference being overwritten.
        if was_occupied && col.data_type.is_varlen() && !self.as_ref().is_null(col_idx, slot) {
            let prev = self.as_ref().var_slots(col_idx)[slot];
            match prev.kind() {
                VarKind::Heap => {
                    let dead = self.as_ref().heap_dead_bytes() + prev.len();
                    self.set_heap_dead_bytes(dead);
                }
                VarKind::Overflow => {
                    let cnt = self.as_ref().overflow_ref_count().saturating_sub(1);
                    self.set_overflow_ref_count(cnt);
                }
                VarKind::Inline => {}
            }
        }

        if matches!(val, Value::Null) {
            if let Some(bm) = self.validity_bitmap_mut(col_idx) {
                bitmap_clear(bm, slot); // Arrow native: 0 = null
            } else {
                return Err(Error::NotNullViolation {
                    column: col.name.clone(),
                });
            }
            if col.data_type.is_varlen() {
                self.col_slice_mut::<VarSlot>(col_idx)[slot] = VarSlot::EMPTY;
            }
            return Ok(());
        }

        if let Some(bm) = self.validity_bitmap_mut(col_idx) {
            bitmap_set(bm, slot); // Arrow native: 1 = valid
        }

        match (col.data_type, val) {
            (DataType::Bool, Value::Bool(v)) => {
                if *v {
                    bitmap_set(self.bool_col_bitmap_mut(col_idx), slot);
                } else {
                    bitmap_clear(self.bool_col_bitmap_mut(col_idx), slot);
                }
            }
            (DataType::Int32, Value::Int32(v)) => {
                self.col_slice_mut::<i32>(col_idx)[slot] = *v;
            }
            (DataType::Int64, Value::Int64(v)) => {
                self.col_slice_mut::<i64>(col_idx)[slot] = *v;
            }
            (DataType::UInt64, Value::UInt64(v)) => {
                self.col_slice_mut::<u64>(col_idx)[slot] = *v;
            }
            (DataType::Float32, Value::Float32(v)) => {
                self.col_slice_mut::<f32>(col_idx)[slot] = *v;
            }
            (DataType::Float64, Value::Float64(v)) => {
                self.col_slice_mut::<f64>(col_idx)[slot] = *v;
            }
            (DataType::Timestamp, Value::Timestamp(v)) => {
                self.col_slice_mut::<i64>(col_idx)[slot] = *v;
            }
            (DataType::VarChar, Value::VarChar(s)) => {
                let vs = self.store_varbytes(s.as_bytes(), longest_in_leaf, overflow)?;
                self.col_slice_mut::<VarSlot>(col_idx)[slot] = vs;
            }
            (DataType::List { .. }, Value::List { values, .. }) => {
                let bytes = super::list::encode_pax_list(values)?;
                let vs = self.store_varbytes(&bytes, longest_in_leaf, overflow)?;
                self.col_slice_mut::<VarSlot>(col_idx)[slot] = vs;
            }
            (DataType::VarBytes, Value::VarBytes(b)) => {
                let vs = self.store_varbytes(b, longest_in_leaf, overflow)?;
                self.col_slice_mut::<VarSlot>(col_idx)[slot] = vs;
            }
            _ => {
                return Err(Error::TypeMismatch {
                    column: col.name.clone(),
                    expected: col.data_type.name(),
                    actual: val.type_name(),
                });
            }
        }
        Ok(())
    }

    fn store_varbytes(
        &mut self,
        bytes: &[u8],
        longest_in_leaf: usize,
        overflow: &mut dyn OverflowWriter,
    ) -> Result<VarSlot> {
        let len = bytes.len();
        if len <= INLINE_MAX_LEN {
            return Ok(VarSlot::inline(bytes));
        }
        if len <= longest_in_leaf {
            let upper = self.as_ref().heap_upper();
            let lower = self.as_ref().heap_lower();
            if upper.saturating_sub(lower) < len {
                return Err(Error::PageFull {
                    page_id: self.as_ref().page_id(),
                });
            }
            let new_upper = upper - len;
            self.buf[new_upper..upper].copy_from_slice(bytes);
            self.set_heap_upper(new_upper);
            Ok(VarSlot::heap(bytes, new_upper as u32))
        } else {
            let table_id = self.as_ref().table_id();
            let first_page = overflow.write_overflow(table_id, bytes)?;
            let cnt = self.as_ref().overflow_ref_count().saturating_add(1);
            self.set_overflow_ref_count(cnt);
            Ok(VarSlot::overflow(bytes, first_page))
        }
    }

    /// Mark a slot as deleted/superseded by `xmax` without moving data.
    pub fn mark_deleted(&mut self, slot: u16, xmax: TxnId) {
        let s = slot as usize;
        let prev = self.as_ref().xmaxs()[s];
        self.xmaxs_mut()[s] = xmax.0;
        bitmap_clear(self.xmax_hint_bitmap_mut(), s);
        if prev == 0 && !xmax.is_none() {
            let dc = self.as_ref().active_delete_count() + 1;
            self.set_active_delete_count(dc);
        }
    }

    /// Clear `xmax` on a slot (used when undoing an aborted delete/update).
    pub fn clear_xmax(&mut self, slot: u16) {
        let s = slot as usize;
        let prev = self.as_ref().xmaxs()[s];
        self.xmaxs_mut()[s] = 0;
        bitmap_clear(self.xmax_hint_bitmap_mut(), s);
        if prev != 0 {
            let dc = self.as_ref().active_delete_count().saturating_sub(1);
            self.set_active_delete_count(dc);
        }
    }

    /// Set hint bit that `xmin[slot]` is committed (and update page `max_commit_ts`).
    pub fn set_xmin_committed_hint(&mut self, slot: u16, commit_ts: u64) {
        bitmap_set(self.xmin_hint_bitmap_mut(), slot as usize);
        self.bump_max_commit_ts(commit_ts);
    }

    /// Forget all hints. They only save looking up how transactions have ended.
    pub(crate) fn clear_hints(&mut self) {
        self.xmin_hint_bitmap_mut().fill(0);
        self.xmax_hint_bitmap_mut().fill(0);
        self.set_max_commit_ts(0);
    }

    /// OR a batch of committed `xmin` hint words into `xmin_committed_hint` and bump `max_commit_ts`.
    pub fn apply_xmin_hints(&mut self, hint_words: &[u64], max_commit_ts: u64) {
        let hints = self.xmin_hint_bitmap_mut();
        assert_eq!(hints.len(), hint_words.len(), "hint bitmap length mismatch");
        for (dst, &src) in hints.iter_mut().zip(hint_words.iter()) {
            *dst |= src;
        }
        self.bump_max_commit_ts(max_commit_ts);
    }

    /// Reclaim a dead/aborted slot, resetting validity & VarSlot so Arrow arrays stay valid.
    ///
    /// Fallible because it rewrites varlen columns through the infallible `col_slice_mut`
    /// accessors, so it must first check this page's column extents against `schema` -- it is
    /// reached directly from WAL redo (`ClearSlot`) on bytes that `PaxLeafRef::new` alone cannot
    /// fully validate (F-042).
    pub fn clear_slot(
        &mut self,
        schema: &TableSchema,
        slot: u16,
        freed_overflows: &mut Vec<PageId>,
    ) -> Result<()> {
        self.as_ref().validate_for_schema(schema)?;
        let s = slot as usize;
        if !self.as_ref().is_occupied(s) {
            return Ok(());
        }
        let page_cols = self.as_ref().num_columns();
        let mut newly_dead_bytes = 0usize;
        let mut freed_ovf_cnt = 0u16;
        for (c, col) in schema.columns.iter().enumerate().take(page_cols) {
            if col.data_type.is_varlen() {
                if !self.as_ref().is_null(c, s) {
                    let vs = self.as_ref().var_slots(c)[s];
                    match vs.kind() {
                        VarKind::Heap => newly_dead_bytes += vs.len(),
                        VarKind::Overflow => {
                            freed_overflows.push(vs.overflow_page());
                            freed_ovf_cnt += 1;
                        }
                        VarKind::Inline => {}
                    }
                }
                self.col_slice_mut::<VarSlot>(c)[s] = VarSlot::EMPTY;
            }
            if let Some(bm) = self.validity_bitmap_mut(c) {
                bitmap_clear(bm, s);
            }
        }
        if newly_dead_bytes > 0 {
            let dead = self.as_ref().heap_dead_bytes() + newly_dead_bytes;
            self.set_heap_dead_bytes(dead);
        }
        if freed_ovf_cnt > 0 {
            let cnt = self
                .as_ref()
                .overflow_ref_count()
                .saturating_sub(freed_ovf_cnt);
            self.set_overflow_ref_count(cnt);
        }
        if self.as_ref().xmaxs()[s] != 0 {
            let dc = self.as_ref().active_delete_count().saturating_sub(1);
            self.set_active_delete_count(dc);
        }
        bitmap_clear(self.occupancy_bitmap_mut(), s);
        bitmap_clear(self.xmin_hint_bitmap_mut(), s);
        bitmap_clear(self.xmax_hint_bitmap_mut(), s);
        self.row_ids_mut()[s] = 0;
        self.xmins_mut()[s] = 0;
        self.xmaxs_mut()[s] = 0;
        let cnt = self.as_ref().occupied_count().saturating_sub(1);
        self.set_occupied_count(cnt);
        Ok(())
    }

    /// Vacuum all slots for which `is_dead(xmin, xmax)` returns `true`.
    pub fn vacuum_dead_slots<F>(
        &mut self,
        schema: &TableSchema,
        is_dead: F,
        freed_overflows: &mut Vec<PageId>,
    ) -> Result<usize>
    where
        F: Fn(TxnId, TxnId) -> bool,
    {
        let mut to_clear = Vec::new();
        {
            let r = self.as_ref();
            let occ = r.occupancy_bitmap();
            let cap = r.slot_capacity();
            let xmins = r.xmins();
            let xmaxs = r.xmaxs();
            for (word_idx, &w) in occ.iter().enumerate() {
                let mut word = w;
                let base = word_idx * 64;
                while word != 0 {
                    let slot = base + word.trailing_zeros() as usize;
                    if slot < cap && is_dead(TxnId(xmins[slot]), TxnId(xmaxs[slot])) {
                        to_clear.push(slot as u16);
                    }
                    word &= word - 1;
                }
            }
        }
        let count = to_clear.len();
        for slot in to_clear {
            self.clear_slot(schema, slot, freed_overflows)?;
        }
        Ok(count)
    }

    /// Clear `xmax` on occupied slots whose `xmax` transaction aborted (e.g. after crash recovery
    /// logical undo), decrementing `active_delete_count` so pages can regain the all-visible fast path.
    pub fn clear_aborted_xmax_slots<F>(&mut self, is_aborted: F) -> usize
    where
        F: Fn(TxnId) -> bool,
    {
        let mut to_clear = Vec::new();
        {
            let r = self.as_ref();
            if r.active_delete_count() == 0 {
                return 0;
            }
            let occ = r.occupancy_bitmap();
            let cap = r.slot_capacity();
            let xmaxs = r.xmaxs();
            for (word_idx, &w) in occ.iter().enumerate() {
                let mut word = w;
                let base = word_idx * 64;
                while word != 0 {
                    let slot = base + word.trailing_zeros() as usize;
                    if slot < cap {
                        let xmax = TxnId(xmaxs[slot]);
                        if !xmax.is_none() && is_aborted(xmax) {
                            to_clear.push(slot as u16);
                        }
                    }
                    word &= word - 1;
                }
            }
        }
        let count = to_clear.len();
        for slot in to_clear {
            self.clear_xmax(slot);
        }
        count
    }

    /// Rebuild this page into a compacted Arrow-backed `PageBuf` (delegates to `PaxLeafRef::build_compacted`).
    pub fn build_compacted(
        &self,
        schema: &TableSchema,
        default_avg_varlen: u32,
        adaptive_resize: bool,
        lsn: Lsn,
    ) -> Result<PageBuf> {
        self.as_ref()
            .build_compacted(schema, default_avg_varlen, adaptive_resize, lsn)
    }

    /// Split this leaf page into two compacted Arrow-native PAX leaf pages (delegates to `PaxLeafRef::split`).
    pub fn split(
        &self,
        schema: &TableSchema,
        right_page_id: PageId,
        default_avg_varlen: u32,
        incoming: IncomingRow,
        overflow: &mut dyn OverflowWriter,
        lsn: Lsn,
    ) -> Result<(RowId, PageBuf, PageBuf)> {
        self.as_ref().split(
            schema,
            right_page_id,
            default_avg_varlen,
            incoming,
            overflow,
            lsn,
        )
    }
}

#[allow(clippy::too_many_arguments)]
fn build_split_half(
    src: &PaxLeafRef<'_>,
    slots: &[u16],
    schema: &TableSchema,
    page_id: PageId,
    prev_leaf: PageId,
    next_leaf: PageId,
    min_key: RowId,
    max_key: RowId,
    incoming: Option<IncomingRow>,
    budget: u32,
    overflow: &mut dyn OverflowWriter,
    lsn: Lsn,
    page_size: usize,
) -> Result<PageBuf> {
    let (schema, layout) = rebuild_layout(src, slots, schema, budget, incoming)?;
    let schema = schema.as_ref();

    let mut buf = PageBuf::new(page_size);
    buf.with_mut(|b| -> Result<()> {
        let mut dst = PaxLeafMut::init(
            b, page_id, schema, &layout, prev_leaf, next_leaf, min_key, max_key, lsn,
        );
        dst.bump_max_commit_ts(src.max_commit_ts());
        for (dst_slot, &src_slot) in slots.iter().enumerate() {
            copy_slot_between_leaves(src, src_slot as usize, &mut dst, dst_slot, schema, overflow)?;
        }
        stamp_page_checksum(b);
        Ok(())
    })?;
    Ok(buf)
}

/// Whether `slots` has versions of more than one row.
fn has_several_rows(src: &PaxLeafRef<'_>, slots: &[u16]) -> bool {
    let mut rows = slots.iter().map(|&slot| src.row_ids()[slot as usize]);
    let first = rows.next();
    rows.any(|row| Some(row) != first)
}

/// The schema and layout for a page that takes over `slots` of `src`.
///
/// This is `schema` if the rows fit with all its columns, and otherwise the columns that `src`
/// stores. Without `incoming` it is also those if a default of the others needs overflow pages.
/// Those always fit, because `src` holds the same rows in a page of the same size.
///
/// It also has room for `incoming` if there is such a layout and less than two rows. With more,
/// the last free slot would go to `incoming`, and the next row would need a new layout again.
fn rebuild_layout<'s>(
    src: &PaxLeafRef<'_>,
    slots: &[u16],
    schema: &'s TableSchema,
    budget: u32,
    incoming: Option<IncomingRow>,
) -> Result<(Cow<'s, TableSchema>, PaxLayout)> {
    if incoming.is_some()
        && !has_several_rows(src, slots)
        && let Some(layout) = fitting_layout(src, slots, schema, budget, incoming)?
    {
        return Ok((Cow::Borrowed(schema), layout));
    }
    if (incoming.is_some() || !src.lacks_long_default(schema))
        && let Some(layout) = fitting_layout(src, slots, schema, budget, None)?
    {
        return Ok((Cow::Borrowed(schema), layout));
    }
    if src.num_columns() < schema.columns.len() {
        let stored = TableSchema {
            columns: schema.columns[..src.num_columns()].to_vec(),
            version: src.schema_version(),
            ..schema.clone()
        };
        if let Some(layout) = fitting_layout(src, slots, &stored, budget, None)? {
            return Ok((Cow::Owned(stored), layout));
        }
    }
    Err(Error::PageFull {
        page_id: src.page_id(),
    })
}

/// A layout with room for `slots` of `src` and `incoming` in the columns of `schema`, if there is
/// one. Prefers free slots for further rows.
fn fitting_layout(
    src: &PaxLeafRef<'_>,
    slots: &[u16],
    schema: &TableSchema,
    budget: u32,
    incoming: Option<IncomingRow>,
) -> Result<Option<PaxLayout>> {
    let page_size = src.buf.len();
    let added = schema.columns.get(src.num_columns()..).unwrap_or_default();
    let longest_default = longest_default_in_leaf(page_size, schema, added);
    let defaults: usize = added
        .iter()
        .filter_map(|col| col.default.as_ref())
        .map(|value| value_heap_bytes(value, longest_default))
        .sum();
    let heap: usize = slots
        .iter()
        .map(|&s| defaults + slot_heap_bytes(src, s as usize, schema))
        .chain(incoming.map(|row| row.heap_bytes))
        .sum();
    let needed_slots = slots.len() + usize::from(incoming.is_some());
    let fits = |layout: &PaxLayout| {
        layout.slot_capacity >= needed_slots && layout.heap_lower + heap <= page_size
    };
    let roomy = PaxLayout::compute(page_size, schema, budget)?;
    if fits(&roomy) {
        return Ok(Some(roomy));
    }
    let tight = PaxLayout::try_for_capacity(page_size, schema, needed_slots.max(MIN_SLOT_CAPACITY));
    Ok(fits(&tight).then_some(tight))
}

/// The most bytes that a stored value of `len` bytes takes in Arrow, besides its view.
fn arrow_payload_bytes(data_type: DataType, len: usize) -> usize {
    if data_type.is_list() {
        // Sparse fixed-width lists can expand from one validity bit to
        // eight data bytes plus validity per element in Arrow.
        len.saturating_mul(65)
    } else if len > INLINE_MAX_LEN {
        len
    } else {
        0
    }
}

/// Stored length of a value of variable length, `0` for all others.
pub(crate) fn varlen_bytes(value: &Value) -> usize {
    match value {
        Value::VarChar(s) => s.len(),
        Value::VarBytes(b) => b.len(),
        Value::List { values, .. } => super::list::packed_len(values),
        _ => 0,
    }
}

/// Bytes that `value` takes in the heap of a leaf, besides its slot.
fn value_heap_bytes(value: &Value, longest_in_leaf: usize) -> usize {
    let len = varlen_bytes(value);
    if len > INLINE_MAX_LEN && len <= longest_in_leaf {
        len
    } else {
        0
    }
}

fn collect_occupied_slots(r: &PaxLeafRef<'_>) -> Vec<u16> {
    let mut slots = Vec::with_capacity(r.occupied_count());
    let occ = r.occupancy_bitmap();
    let cap = r.slot_capacity();
    for (word_idx, &w) in occ.iter().enumerate() {
        let mut word = w;
        let base = word_idx * 64;
        while word != 0 {
            let s = base + word.trailing_zeros() as usize;
            if s < cap {
                slots.push(s as u16);
            }
            word &= word - 1;
        }
    }
    slots
}

fn slot_heap_bytes(src: &PaxLeafRef<'_>, slot: usize, schema: &TableSchema) -> usize {
    let page_cols = src.num_columns();
    let mut sum = 0usize;
    for (c, col) in schema.columns.iter().enumerate().take(page_cols) {
        if col.data_type.is_varlen() && !src.is_null(c, slot) {
            let vs = src.var_slots(c)[slot];
            if vs.kind() == VarKind::Heap {
                sum += vs.len();
            }
        }
    }
    sum
}

/// Copy one occupied slot from `src` to `dst` directly without moving overflow pages on disk.
fn copy_slot_between_leaves(
    src: &PaxLeafRef<'_>,
    src_slot: usize,
    dst: &mut PaxLeafMut<'_>,
    dst_slot: usize,
    schema: &TableSchema,
    overflow: &mut dyn OverflowWriter,
) -> Result<()> {
    let src_cols = src.num_columns();
    let added = schema.columns.get(src_cols..).unwrap_or_default();
    let longest_default = match added {
        [] => 0,
        _ => longest_default_in_leaf(dst.buf.len(), schema, added),
    };

    for (c, col) in schema.columns.iter().enumerate() {
        if c >= src_cols {
            let def = col.default.clone().unwrap_or(Value::Null);
            dst.write_column_value(c, col, dst_slot, &def, false, longest_default, overflow)?;
            continue;
        }
        if src.is_null(c, src_slot) {
            if let Some(bm) = dst.validity_bitmap_mut(c) {
                bitmap_clear(bm, dst_slot);
            }
            if col.data_type.is_varlen() {
                dst.col_slice_mut::<VarSlot>(c)[dst_slot] = VarSlot::EMPTY;
            }
            continue;
        }
        if let Some(bm) = dst.validity_bitmap_mut(c) {
            bitmap_set(bm, dst_slot);
        }
        match col.data_type {
            DataType::Bool => {
                if bitmap_get(src.bool_col_bitmap(c), src_slot) {
                    bitmap_set(dst.bool_col_bitmap_mut(c), dst_slot);
                } else {
                    bitmap_clear(dst.bool_col_bitmap_mut(c), dst_slot);
                }
            }
            DataType::Int32 => {
                dst.col_slice_mut::<i32>(c)[dst_slot] = src.col_slice::<i32>(c)[src_slot];
            }
            DataType::Int64 => {
                dst.col_slice_mut::<i64>(c)[dst_slot] = src.col_slice::<i64>(c)[src_slot];
            }
            DataType::UInt64 => {
                dst.col_slice_mut::<u64>(c)[dst_slot] = src.col_slice::<u64>(c)[src_slot];
            }
            DataType::Float32 => {
                dst.col_slice_mut::<f32>(c)[dst_slot] = src.col_slice::<f32>(c)[src_slot];
            }
            DataType::Float64 => {
                dst.col_slice_mut::<f64>(c)[dst_slot] = src.col_slice::<f64>(c)[src_slot];
            }
            DataType::Timestamp => {
                dst.col_slice_mut::<i64>(c)[dst_slot] = src.col_slice::<i64>(c)[src_slot];
            }
            DataType::VarChar | DataType::VarBytes | DataType::List { .. } => {
                let vs = src.var_slots(c)[src_slot];
                let new_vs = match vs.kind() {
                    VarKind::Inline => vs,
                    VarKind::Overflow => {
                        let cnt = dst.as_ref().overflow_ref_count().saturating_add(1);
                        dst.set_overflow_ref_count(cnt);
                        vs
                    }
                    VarKind::Heap => {
                        let bytes = src.heap_slice(vs)?;
                        let upper = dst.as_ref().heap_upper();
                        let lower = dst.as_ref().heap_lower();
                        if upper.saturating_sub(lower) < bytes.len() {
                            return Err(Error::PageFull {
                                page_id: dst.as_ref().page_id(),
                            });
                        }
                        let new_upper = upper - bytes.len();
                        dst.buf[new_upper..upper].copy_from_slice(bytes);
                        dst.set_heap_upper(new_upper);
                        VarSlot::heap(bytes, new_upper as u32)
                    }
                };
                dst.col_slice_mut::<VarSlot>(c)[dst_slot] = new_vs;
            }
        }
    }

    dst.row_ids_mut()[dst_slot] = src.row_ids()[src_slot];
    let xmin = src.xmins()[src_slot];
    let xmax = src.xmaxs()[src_slot];
    dst.xmins_mut()[dst_slot] = xmin;
    dst.xmaxs_mut()[dst_slot] = xmax;

    if bitmap_get(src.xmin_hint_bitmap(), src_slot) {
        bitmap_set(dst.xmin_hint_bitmap_mut(), dst_slot);
    }
    if bitmap_get(src.xmax_hint_bitmap(), src_slot) {
        bitmap_set(dst.xmax_hint_bitmap_mut(), dst_slot);
    }

    bitmap_set(dst.occupancy_bitmap_mut(), dst_slot);
    let cnt = dst.as_ref().occupied_count() + 1;
    dst.set_occupied_count(cnt);
    if xmax != 0 {
        let dc = dst.as_ref().active_delete_count() + 1;
        dst.set_active_delete_count(dc);
    }

    Ok(())
}

// --- Packed u64 LSB-first bitmap helpers (Arrow compatible) ---

#[inline]
pub fn bitmap_get(bm: &[u64], idx: usize) -> bool {
    (bm[idx >> 6] & (1u64 << (idx & 63))) != 0
}

#[inline]
pub fn bitmap_set(bm: &mut [u64], idx: usize) {
    bm[idx >> 6] |= 1u64 << (idx & 63);
}

#[inline]
pub fn bitmap_clear(bm: &mut [u64], idx: usize) {
    bm[idx >> 6] &= !(1u64 << (idx & 63));
}
