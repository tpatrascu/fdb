//! Shared checksummed columnar block codec (`ColumnarBlock`) and CDC entry encoding.
//!
//! Wire layout (`ColumnarBlock`, Format v1):
//! ```text
//!   [0..4]   magic: "FDBB"
//!   [4..8]   row_count: u32
//!   [8..12]  col_count: u32
//!   [12..16] flags: u32  (bit 0: HAS_WEIGHTS, bit 1: HAS_KEYS [reserved])
//!   [16..20] payload_len: u32
//!   [20..24] crc32c: u32  (CRC32C over [4..20] || [24 .. 24 + payload_len])
//!   [24..]   payload:
//!              col_types:       [DataType u8; col_count]
//!              nullable_bits:   [u8; ceil(col_count / 8)]
//!              has_nulls_bits:  [u8; ceil(col_count / 8)]
//!              for col in 0..col_count:
//!                if has_nulls_bits[col]:
//!                  validity:    [u8; ceil(row_count / 8)]  (LSB-first, 1 = valid)
//!                data:
//!                  Bool       => [u8; ceil(row_count / 8)] (LSB-first)
//!                  Int32      => [i32 LE; row_count]
//!                  Int64      => [i64 LE; row_count]
//!                  UInt64     => [u64 LE; row_count]
//!                  Float32    => [f32 LE; row_count]
//!                  Float64    => [f64 LE; row_count]
//!                  Timestamp  => [i64 LE; row_count]
//!                  VarChar / VarBytes =>
//!                    offsets: [u32 LE; row_count + 1]
//!                    bytes:   [u8; offsets[row_count]]
//!              if HAS_WEIGHTS:
//!                weights: [i64 LE; row_count]
//! ```
//!
//! The checksum covers the header's own fields as well as the payload. Only the magic at
//! `[0..4]` is excluded, because it is validated by direct comparison before the CRC is even
//! read. Covering `row_count`, `col_count`, `flags` and `payload_len` matters because this codec
//! is the shared format for the Phase 4B-5 spill `.run` and `ColumnarSpine` `.spine` files,
//! which have **no** outer checksum of their own: inside `.clog`/`wal.log` a flipped header bit
//! would be caught by the enclosing frame CRC, but in a `.run` file nothing else would notice.
//!
//! Designed to be self-describing (data types and nullability are embedded in the header)
//! so CDC blocks remain decodable even after `DROP TABLE`, and reusable by Phases 4B-5
//! spill `.run` and `ColumnarSpine` `.spine` files.

use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int32Array,
    Int64Array, ListArray, RecordBatch, RecordBatchOptions, StringViewArray,
    TimestampMicrosecondArray, UInt64Array,
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{Field, Schema, SchemaRef};

use crate::cdc::{CdcDdlEvent, CdcEntry};
use crate::checksum::{crc32c, crc32c_update};
use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, arrow_type_to_fdb, value_to_array, zero_col_record_batch};
use crate::exec::spill::{MemoryReservation, exec_batch_memory_bytes};
use crate::types::{
    ColumnDef, DataType, TableId, TableSchema, Value, decode_key_columns, encode_key_columns,
    read_i64, read_slice, read_u8, read_u32,
};

pub const BLOCK_MAGIC: [u8; 4] = *b"FDBB";
pub const BLOCK_HEADER_LEN: usize = 24;
pub const FLAG_HAS_WEIGHTS: u32 = 1 << 0;
/// Present in `.run` / `.spine` blocks carrying packed order-preserving encoded sort keys.
///
/// `decode_exec_batch*` (CDC path) intentionally rejects this flag so a `.run` block can never be
/// silently decoded as keyless inside `.clog` / `wal.log`; `.run` / `.spine` readers call
/// `decode_keyed_exec_batch`.
pub const FLAG_HAS_KEYS: u32 = 1 << 1;

#[cfg(test)]
thread_local! {
    /// Per-thread so concurrently running tests cannot perturb each other's counts.
    static TEST_SCAN_OUTPUT_KEYS_BUILT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[cfg(test)]
pub(crate) fn reset_scan_output_keys_built() {
    TEST_SCAN_OUTPUT_KEYS_BUILT.with(|c| c.set(0));
}

/// Scan outputs that materialized encoded keys on this thread since the last reset.
#[cfg(test)]
pub(crate) fn scan_output_keys_built() -> usize {
    TEST_SCAN_OUTPUT_KEYS_BUILT.with(std::cell::Cell::get)
}

/// Test probe: count scan outputs that materialized encoded keys. No-op outside tests.
#[inline]
pub(crate) fn note_scan_output_key_built() {
    #[cfg(test)]
    TEST_SCAN_OUTPUT_KEYS_BUILT.with(|c| c.set(c.get() + 1));
}

/// Contiguous packed order-preserving encoded keys for a batch of `N` rows.
///
/// Row `i`'s key slice is `&bytes[offsets[i] as usize .. offsets[i + 1] as usize]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EncodedKeys {
    pub offsets: Vec<u32>,
    pub bytes: Vec<u8>,
}

impl Default for EncodedKeys {
    fn default() -> Self {
        Self::new()
    }
}

impl EncodedKeys {
    #[inline]
    pub fn new() -> Self {
        Self {
            offsets: vec![0],
            bytes: Vec::new(),
        }
    }

    pub fn with_capacity(rows: usize, byte_cap: usize) -> Self {
        let mut offsets = Vec::with_capacity(rows.saturating_add(1));
        offsets.push(0);
        Self {
            offsets,
            bytes: Vec::with_capacity(byte_cap),
        }
    }

    /// Pack per-row `Vec<u8>` keys into flat contiguous storage.
    pub fn from_row_keys(row_keys: &[Vec<u8>]) -> Result<Self> {
        let total_bytes: usize = row_keys.iter().map(Vec::len).sum();
        if total_bytes > u32::MAX as usize {
            return Err(Error::Unsupported(
                "ColumnarBlock encoded keys exceed u32::MAX bytes".into(),
            ));
        }
        let mut out = Self::with_capacity(row_keys.len(), total_bytes);
        for k in row_keys {
            out.push_key(k)?;
        }
        Ok(out)
    }

    /// Append one row's encoded key bytes.
    #[inline]
    pub fn push_key(&mut self, key: &[u8]) -> Result<()> {
        let next_len = self
            .bytes
            .len()
            .checked_add(key.len())
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| {
                Error::Unsupported("ColumnarBlock encoded keys exceed u32::MAX bytes".into())
            })?;
        self.bytes.extend_from_slice(key);
        self.offsets.push(next_len);
        Ok(())
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.offsets.len().saturating_sub(1)
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub(crate) fn validate_for_rows(&self, row_count: usize) -> Result<()> {
        if row_count.checked_add(1) != Some(self.offsets.len()) {
            return Err(Error::InvalidSchema(format!(
                "EncodedKeys offset count {} must be one more than row count {row_count}",
                self.offsets.len()
            )));
        }
        validate_offsets(&self.offsets)?;
        if self.offsets.last().copied() != u32::try_from(self.bytes.len()).ok() {
            return Err(Error::InvalidSchema(
                "EncodedKeys offsets do not match packed byte buffer".into(),
            ));
        }
        Ok(())
    }

    #[inline]
    pub fn key_at(&self, row: usize) -> &[u8] {
        let start = self.offsets[row] as usize;
        let end = self.offsets[row + 1] as usize;
        &self.bytes[start..end]
    }

    /// Approximate heap memory consumed by this key buffer.
    #[inline]
    pub fn memory_bytes(&self) -> usize {
        self.offsets
            .capacity()
            .saturating_mul(4)
            .saturating_add(self.bytes.capacity())
    }

    /// Exact heap bytes required by [`Self::take`] for `indices`.
    pub(crate) fn take_memory_bytes(&self, indices: &[u32]) -> usize {
        if indices.is_empty() {
            return 4;
        }
        let mut total = 0usize;
        for &idx in indices {
            let i = idx as usize;
            total = total.saturating_add((self.offsets[i + 1] - self.offsets[i]) as usize);
        }
        indices
            .len()
            .saturating_add(1)
            .saturating_mul(4)
            .saturating_add(total)
    }

    /// Exact heap bytes required by [`Self::slice`] for `[offset .. offset + len)`.
    pub(crate) fn slice_memory_bytes(&self, offset: usize, len: usize) -> usize {
        if len == 0 {
            return 4;
        }
        let byte_len = (self.offsets[offset + len] - self.offsets[offset]) as usize;
        len.saturating_add(1)
            .saturating_mul(4)
            .saturating_add(byte_len)
    }

    /// Gather keys at `indices` into a fresh packed `EncodedKeys`.
    pub fn take(&self, indices: &[u32]) -> Result<Self> {
        let mut total = 0usize;
        for &idx in indices {
            let i = idx as usize;
            total = total.saturating_add((self.offsets[i + 1] - self.offsets[i]) as usize);
        }
        if total > u32::MAX as usize {
            return Err(Error::Unsupported(
                "ColumnarBlock encoded keys exceed u32::MAX bytes".into(),
            ));
        }
        let mut out = Self::with_capacity(indices.len(), total);
        for &idx in indices {
            out.push_key(self.key_at(idx as usize))?;
        }
        Ok(out)
    }

    /// Slice rows `[offset .. offset + len)` into a fresh packed `EncodedKeys`.
    pub fn slice(&self, offset: usize, len: usize) -> Self {
        if len == 0 {
            return Self::new();
        }
        let byte_start = self.offsets[offset] as usize;
        let byte_end = self.offsets[offset + len] as usize;
        let base = self.offsets[offset];
        let mut offsets = Vec::with_capacity(len + 1);
        for &off in &self.offsets[offset..=offset + len] {
            offsets.push(off - base);
        }
        Self {
            offsets,
            bytes: self.bytes[byte_start..byte_end].to_vec(),
        }
    }
}

/// Length of the header region the CRC covers: everything after the magic (`row_count`,
/// `col_count`, `flags`, `payload_len`) up to but not including the checksum field itself.
const BLOCK_CRC_HEADER_LEN: usize = 16;

/// CRC32C of a `ColumnarBlock`'s covered header bytes followed by its payload.
///
/// Encoder and decoder both go through this so the covered region can never drift between them.
#[inline]
fn block_crc(covered_header: &[u8], payload: &[u8]) -> u32 {
    crc32c_update(crc32c(covered_header), payload)
}

pub(crate) const ENTRY_TAG_ZSET_DELTA: u8 = 1;
pub(crate) const ENTRY_TAG_DDL: u8 = 2;
/// Rows of a materialized view. Only `FDBZ` frames contain it. Every decoder of `.clog` files in
/// this module rejects it as unknown.
pub(crate) const ENTRY_TAG_VIEW_ROWS: u8 = 3;

/// Smallest number of bytes any `CdcEntry` can occupy, used to bound an untrusted entry count
/// before reserving for it.
///
/// Derived from `encode_cdc_entry` + `encode_cdc_ddl`: the cheapest variant is
/// `CdcEntry::Ddl(CdcDdlEvent::DropTable)` = entry tag (1) + DDL tag (1) + `table_id` u32 (4).
/// Every other variant is strictly larger (`ZSetDelta` alone carries a 24-byte `ColumnarBlock`
/// header), so this is a true lower bound.
pub(crate) const MIN_CDC_ENTRY_ENCODED_LEN: usize = 6;

const DDL_TAG_CREATE_TABLE: u8 = 1;
const DDL_TAG_ADD_COLUMN: u8 = 2;
const DDL_TAG_RENAME_TABLE: u8 = 4;
const DDL_TAG_DROP_TABLE: u8 = 3;

#[inline]
fn bit_bytes(n: usize) -> usize {
    n.div_ceil(8)
}

#[inline]
fn set_bit(buf: &mut [u8], idx: usize) {
    buf[idx >> 3] |= 1u8 << (idx & 7);
}

#[inline]
fn get_bit(buf: &[u8], idx: usize) -> bool {
    (buf[idx >> 3] & (1u8 << (idx & 7))) != 0
}

/// Encode a `BooleanBuffer` (with arbitrary starting bit offset) into `ceil(len / 8)` LSB-first bytes.
fn encode_boolean_buffer(bb: &BooleanBuffer, out: &mut Vec<u8>) {
    let n = bb.len();
    let nbytes = bit_bytes(n);
    if nbytes == 0 {
        return;
    }
    let start = out.len();
    if bb.offset().is_multiple_of(8) {
        let byte_off = bb.offset() / 8;
        let raw = &bb.inner().as_slice()[byte_off..byte_off + nbytes];
        out.extend_from_slice(raw);
        let rem = n & 7;
        if rem != 0 {
            let mask = (1u8 << rem) - 1;
            out[start + nbytes - 1] &= mask;
        }
    } else {
        out.resize(start + nbytes, 0);
        let dst = &mut out[start..start + nbytes];
        for i in 0..n {
            if bb.value(i) {
                set_bit(dst, i);
            }
        }
    }
}

fn decode_boolean_buffer(bytes: &[u8], bit_len: usize) -> BooleanBuffer {
    let copied = Buffer::from_slice_ref(bytes);
    BooleanBuffer::new(copied, 0, bit_len)
}

fn decode_null_buffer(bytes: &[u8], row_count: usize) -> NullBuffer {
    NullBuffer::new(decode_boolean_buffer(bytes, row_count))
}

/// Encode an `ExecBatch` (without encoded sort keys) into a checksummed `ColumnarBlock`.
pub fn encode_exec_batch(batch: &ExecBatch, out: &mut Vec<u8>) -> Result<()> {
    encode_keyed_exec_batch(batch, None, out)
}

/// Encode an `ExecBatch` with optional packed order-preserving sort keys (`FLAG_HAS_KEYS`)
/// into a checksummed `ColumnarBlock`.
pub fn encode_keyed_exec_batch(
    batch: &ExecBatch,
    keys: Option<&EncodedKeys>,
    out: &mut Vec<u8>,
) -> Result<()> {
    let start = out.len();
    let result = append_keyed_exec_batch(batch, keys, out);
    if result.is_err() {
        out.truncate(start);
    }
    result
}

fn column_data_encoded_len(col: &dyn Array, dt: DataType) -> Result<usize> {
    let rows = col.len();
    match dt {
        DataType::Bool => Ok(bit_bytes(rows)),
        DataType::Int32 | DataType::Float32 => Ok(rows.saturating_mul(4)),
        DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::Timestamp => {
            Ok(rows.saturating_mul(8))
        }
        DataType::VarChar => {
            let values = col
                .as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or_else(|| {
                    Error::InvalidSchema("expected StringViewArray for VarChar column".into())
                })?;
            Ok(values
                .iter()
                .flatten()
                .fold(rows.saturating_add(1).saturating_mul(4), |n, s| {
                    n.saturating_add(s.len())
                }))
        }
        DataType::VarBytes => {
            let values = col
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .ok_or_else(|| {
                    Error::InvalidSchema("expected BinaryViewArray for VarBytes column".into())
                })?;
            Ok(values
                .iter()
                .flatten()
                .fold(rows.saturating_add(1).saturating_mul(4), |n, s| {
                    n.saturating_add(s.len())
                }))
        }
        DataType::List { .. } => {
            let list = col
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| Error::InvalidSchema("expected ListArray for List column".into()))?;
            let elem_dt = dt.element_type().unwrap();
            let offsets_bytes = rows.saturating_add(1).saturating_mul(4);
            let child_len = if rows == 0 {
                0
            } else {
                let offs = list.value_offsets();
                (offs[rows] as usize).saturating_sub(offs[0] as usize)
            };
            let child = if child_len == 0 {
                list.values().slice(0, 0)
            } else {
                let start = list.value_offsets()[0] as usize;
                list.values().slice(start, child_len)
            };
            let child_null_bytes = if child.null_count() > 0 {
                bit_bytes(child_len)
            } else {
                0
            };
            let child_data_bytes = column_data_encoded_len(child.as_ref(), elem_dt)?;
            Ok(offsets_bytes
                .saturating_add(1) // child_has_nulls byte
                .saturating_add(child_null_bytes)
                .saturating_add(child_data_bytes))
        }
    }
}

fn encode_column_data(col: &dyn Array, dt: DataType, payload: &mut Vec<u8>) -> Result<()> {
    let row_count = col.len();
    match dt {
        DataType::Bool => {
            let arr = col.as_any().downcast_ref::<BooleanArray>().ok_or_else(|| {
                Error::InvalidSchema("expected BooleanArray for Bool column".into())
            })?;
            encode_boolean_buffer(arr.values(), payload);
        }
        DataType::Int32 => {
            let arr = col.as_any().downcast_ref::<Int32Array>().ok_or_else(|| {
                Error::InvalidSchema("expected Int32Array for Int32 column".into())
            })?;
            for &v in arr.values().iter() {
                payload.extend_from_slice(&v.to_le_bytes());
            }
        }
        DataType::Int64 => {
            let arr = col.as_any().downcast_ref::<Int64Array>().ok_or_else(|| {
                Error::InvalidSchema("expected Int64Array for Int64 column".into())
            })?;
            for &v in arr.values().iter() {
                payload.extend_from_slice(&v.to_le_bytes());
            }
        }
        DataType::UInt64 => {
            let arr = col.as_any().downcast_ref::<UInt64Array>().ok_or_else(|| {
                Error::InvalidSchema("expected UInt64Array for UInt64 column".into())
            })?;
            for &v in arr.values().iter() {
                payload.extend_from_slice(&v.to_le_bytes());
            }
        }
        DataType::Float32 => {
            let arr = col.as_any().downcast_ref::<Float32Array>().ok_or_else(|| {
                Error::InvalidSchema("expected Float32Array for Float32 column".into())
            })?;
            for &v in arr.values().iter() {
                payload.extend_from_slice(&v.to_bits().to_le_bytes());
            }
        }
        DataType::Float64 => {
            let arr = col.as_any().downcast_ref::<Float64Array>().ok_or_else(|| {
                Error::InvalidSchema("expected Float64Array for Float64 column".into())
            })?;
            for &v in arr.values().iter() {
                payload.extend_from_slice(&v.to_bits().to_le_bytes());
            }
        }
        DataType::Timestamp => {
            let arr = col
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .ok_or_else(|| {
                    Error::InvalidSchema(
                        "expected TimestampMicrosecondArray for Timestamp column".into(),
                    )
                })?;
            for &v in arr.values().iter() {
                payload.extend_from_slice(&v.to_le_bytes());
            }
        }
        DataType::VarChar => {
            let arr = col
                .as_any()
                .downcast_ref::<StringViewArray>()
                .ok_or_else(|| {
                    Error::InvalidSchema("expected StringViewArray for VarChar column".into())
                })?;
            let mut total_bytes: u32 = 0;
            payload.extend_from_slice(&0u32.to_le_bytes());
            for r in 0..row_count {
                let len = if arr.is_null(r) {
                    0u32
                } else {
                    u32::try_from(arr.value(r).len())
                        .map_err(|_| Error::Unsupported("VarChar value exceeds u32::MAX".into()))?
                };
                total_bytes = total_bytes.checked_add(len).ok_or_else(|| {
                    Error::Unsupported("ColumnarBlock VarChar bytes exceed u32::MAX".into())
                })?;
                payload.extend_from_slice(&total_bytes.to_le_bytes());
            }
            for r in 0..row_count {
                if !arr.is_null(r) {
                    payload.extend_from_slice(arr.value(r).as_bytes());
                }
            }
        }
        DataType::VarBytes => {
            let arr = col
                .as_any()
                .downcast_ref::<BinaryViewArray>()
                .ok_or_else(|| {
                    Error::InvalidSchema("expected BinaryViewArray for VarBytes column".into())
                })?;
            let mut total_bytes: u32 = 0;
            payload.extend_from_slice(&0u32.to_le_bytes());
            for r in 0..row_count {
                let len = if arr.is_null(r) {
                    0u32
                } else {
                    u32::try_from(arr.value(r).len())
                        .map_err(|_| Error::Unsupported("VarBytes value exceeds u32::MAX".into()))?
                };
                total_bytes = total_bytes.checked_add(len).ok_or_else(|| {
                    Error::Unsupported("ColumnarBlock VarBytes bytes exceed u32::MAX".into())
                })?;
                payload.extend_from_slice(&total_bytes.to_le_bytes());
            }
            for r in 0..row_count {
                if !arr.is_null(r) {
                    payload.extend_from_slice(arr.value(r));
                }
            }
        }
        DataType::List { .. } => {
            let list = col
                .as_any()
                .downcast_ref::<ListArray>()
                .ok_or_else(|| Error::InvalidSchema("expected ListArray for List column".into()))?;
            let elem_dt = dt.element_type().unwrap();
            let offs = list.value_offsets();
            let base = if row_count == 0 { 0 } else { offs[0] };
            for &off in &offs[..=row_count] {
                let rel = off.checked_sub(base).ok_or_else(|| {
                    Error::InvalidSchema("non-monotonic ListArray offsets".into())
                })?;
                let rel_u32 = u32::try_from(rel)
                    .map_err(|_| Error::InvalidSchema("negative ListArray offset".into()))?;
                payload.extend_from_slice(&rel_u32.to_le_bytes());
            }
            let child_len = if row_count == 0 {
                0
            } else {
                (offs[row_count] - base) as usize
            };
            let child = if child_len == 0 {
                list.values().slice(0, 0)
            } else {
                list.values().slice(base as usize, child_len)
            };
            if child.null_count() > 0 {
                payload.push(1);
                let nulls = child
                    .nulls()
                    .expect("child array with null_count > 0 must have NullBuffer");
                encode_boolean_buffer(nulls.inner(), payload);
            } else {
                payload.push(0);
            }
            encode_column_data(child.as_ref(), elem_dt, payload)?;
        }
    }
    Ok(())
}

fn decode_column_data(
    cur: &mut &[u8],
    dt: DataType,
    row_count: usize,
    nulls: Option<NullBuffer>,
) -> Result<ArrayRef> {
    let arr: ArrayRef = match dt {
        DataType::Bool => {
            let raw = read_slice(cur, bit_bytes(row_count))?;
            let bb = decode_boolean_buffer(raw, row_count);
            Arc::new(BooleanArray::new(bb, nulls))
        }
        DataType::Int32 => {
            let raw = read_slice(
                cur,
                row_count.checked_mul(4).ok_or_else(|| {
                    Error::InvalidSchema("Int32 column byte length overflow".into())
                })?,
            )?;
            let mut vals = Vec::with_capacity(row_count);
            for &chunk in raw.as_chunks::<4>().0 {
                vals.push(i32::from_le_bytes(chunk));
            }
            Arc::new(Int32Array::new(ScalarBuffer::from(vals), nulls))
        }
        DataType::Int64 => {
            let raw = read_slice(
                cur,
                row_count.checked_mul(8).ok_or_else(|| {
                    Error::InvalidSchema("Int64 column byte length overflow".into())
                })?,
            )?;
            let mut vals = Vec::with_capacity(row_count);
            for &chunk in raw.as_chunks::<8>().0 {
                vals.push(i64::from_le_bytes(chunk));
            }
            Arc::new(Int64Array::new(ScalarBuffer::from(vals), nulls))
        }
        DataType::UInt64 => {
            let raw = read_slice(
                cur,
                row_count.checked_mul(8).ok_or_else(|| {
                    Error::InvalidSchema("UInt64 column byte length overflow".into())
                })?,
            )?;
            let mut vals = Vec::with_capacity(row_count);
            for &chunk in raw.as_chunks::<8>().0 {
                vals.push(u64::from_le_bytes(chunk));
            }
            Arc::new(UInt64Array::new(ScalarBuffer::from(vals), nulls))
        }
        DataType::Float32 => {
            let raw = read_slice(
                cur,
                row_count.checked_mul(4).ok_or_else(|| {
                    Error::InvalidSchema("Float32 column byte length overflow".into())
                })?,
            )?;
            let mut vals = Vec::with_capacity(row_count);
            for &chunk in raw.as_chunks::<4>().0 {
                vals.push(f32::from_bits(u32::from_le_bytes(chunk)));
            }
            Arc::new(Float32Array::new(ScalarBuffer::from(vals), nulls))
        }
        DataType::Float64 => {
            let raw = read_slice(
                cur,
                row_count.checked_mul(8).ok_or_else(|| {
                    Error::InvalidSchema("Float64 column byte length overflow".into())
                })?,
            )?;
            let mut vals = Vec::with_capacity(row_count);
            for &chunk in raw.as_chunks::<8>().0 {
                vals.push(f64::from_bits(u64::from_le_bytes(chunk)));
            }
            Arc::new(Float64Array::new(ScalarBuffer::from(vals), nulls))
        }
        DataType::Timestamp => {
            let raw = read_slice(
                cur,
                row_count.checked_mul(8).ok_or_else(|| {
                    Error::InvalidSchema("Timestamp column byte length overflow".into())
                })?,
            )?;
            let mut vals = Vec::with_capacity(row_count);
            for &chunk in raw.as_chunks::<8>().0 {
                vals.push(i64::from_le_bytes(chunk));
            }
            Arc::new(TimestampMicrosecondArray::new(
                ScalarBuffer::from(vals),
                nulls,
            ))
        }
        DataType::VarChar => {
            let offsets = read_offsets(cur, row_count)?;
            let total_bytes = *offsets.last().unwrap() as usize;
            let data = read_slice(cur, total_bytes)?;
            let mut builder = StringViewBuilder::with_capacity(row_count)
                .with_fixed_block_size(total_bytes.max(1) as u32);
            for r in 0..row_count {
                if nulls.as_ref().is_some_and(|n| n.is_null(r)) {
                    builder.append_null();
                } else {
                    let s = offsets[r] as usize;
                    let e = offsets[r + 1] as usize;
                    let text = std::str::from_utf8(&data[s..e]).map_err(|err| {
                        Error::InvalidSchema(format!(
                            "invalid UTF-8 in ColumnarBlock VarChar row {r}: {err}"
                        ))
                    })?;
                    builder.try_append_value(text)?;
                }
            }
            Arc::new(builder.finish())
        }
        DataType::VarBytes => {
            let offsets = read_offsets(cur, row_count)?;
            let total_bytes = *offsets.last().unwrap() as usize;
            let data = read_slice(cur, total_bytes)?;
            let mut builder = BinaryViewBuilder::with_capacity(row_count)
                .with_fixed_block_size(total_bytes.max(1) as u32);
            for r in 0..row_count {
                if nulls.as_ref().is_some_and(|n| n.is_null(r)) {
                    builder.append_null();
                } else {
                    let s = offsets[r] as usize;
                    let e = offsets[r + 1] as usize;
                    builder.try_append_value(&data[s..e])?;
                }
            }
            Arc::new(builder.finish())
        }
        DataType::List { .. } => {
            let offsets_u32 = read_offsets(cur, row_count)?;
            let mut offsets_i32 = Vec::with_capacity(offsets_u32.len());
            for off in offsets_u32 {
                let off_i32 = i32::try_from(off).map_err(|_| {
                    Error::InvalidSchema("ListArray offset exceeds i32::MAX".into())
                })?;
                offsets_i32.push(off_i32);
            }
            let child_len = *offsets_i32.last().unwrap() as usize;
            let child_has_nulls = read_u8(cur)?;
            if child_has_nulls > 1 {
                return Err(Error::InvalidSchema(format!(
                    "invalid List child_has_nulls flag {child_has_nulls}"
                )));
            }
            let child_nulls = if child_has_nulls != 0 {
                let nb = read_slice(cur, bit_bytes(child_len))?;
                Some(decode_null_buffer(nb, child_len))
            } else {
                None
            };
            let elem_dt = dt.element_type().unwrap();
            let child_arr = decode_column_data(cur, elem_dt, child_len, child_nulls)?;
            let field = Arc::new(Field::new("item", elem_dt.to_arrow_type(), true));
            let offset_buf = OffsetBuffer::new(ScalarBuffer::from(offsets_i32));
            Arc::new(ListArray::try_new(field, offset_buf, child_arr, nulls)?)
        }
    };
    Ok(arr)
}

/// Exact encoded length, used by spill writers before allocating the block buffer.
pub(crate) fn keyed_exec_batch_len(batch: &ExecBatch, keys: Option<&EncodedKeys>) -> Result<usize> {
    let rows = batch.num_rows();
    let cols = batch.num_columns();
    let mut len = BLOCK_HEADER_LEN + 2 * bit_bytes(cols);
    for col in batch.batch.columns() {
        let dt = arrow_type_to_fdb(col.data_type())?;
        len = len.saturating_add(dt.encoded_len());
        if col.null_count() > 0 {
            len = len.saturating_add(bit_bytes(rows));
        }
        len = len.saturating_add(column_data_encoded_len(col.as_ref(), dt)?);
    }
    if let Some(keys) = keys {
        len = len
            .saturating_add(keys.offsets.len().saturating_mul(4))
            .saturating_add(keys.bytes.len());
    }
    if batch.weights.is_some() {
        len = len.saturating_add(rows.saturating_mul(8));
    }
    u32::try_from(len - BLOCK_HEADER_LEN)
        .map_err(|_| Error::Unsupported("ColumnarBlock payload exceeds u32::MAX".into()))?;
    Ok(len)
}

fn append_keyed_exec_batch(
    batch: &ExecBatch,
    keys: Option<&EncodedKeys>,
    payload: &mut Vec<u8>,
) -> Result<()> {
    let row_count = batch.num_rows();
    let col_count = batch.num_columns();
    let row_count_u32 = u32::try_from(row_count)
        .map_err(|_| Error::Unsupported("ColumnarBlock row count exceeds u32::MAX".into()))?;
    let col_count_u32 = u32::try_from(col_count)
        .map_err(|_| Error::Unsupported("ColumnarBlock column count exceeds u32::MAX".into()))?;

    let mut flags = 0u32;
    if let Some(weights) = &batch.weights {
        if weights.len() != row_count {
            return Err(Error::InvalidSchema(format!(
                "ExecBatch weights length {} != row_count {row_count}",
                weights.len()
            )));
        }
        if weights.null_count() != 0 {
            return Err(Error::InvalidSchema(
                "ExecBatch weights must not contain NULLs".into(),
            ));
        }
        flags |= FLAG_HAS_WEIGHTS;
    }
    if let Some(k) = keys {
        k.validate_for_rows(row_count)?;
        flags |= FLAG_HAS_KEYS;
    }

    let schema = batch.batch.schema_ref();
    let mut col_types = Vec::with_capacity(col_count);
    let mut nullable_bits = vec![0u8; bit_bytes(col_count)];
    let mut has_nulls_bits = vec![0u8; bit_bytes(col_count)];

    for (i, field) in schema.fields().iter().enumerate() {
        let dt = arrow_type_to_fdb(field.data_type())?;
        col_types.push(dt);
        if field.is_nullable() {
            set_bit(&mut nullable_bits, i);
        }
        let col = batch.batch.column(i);
        if col.null_count() > 0 {
            set_bit(&mut has_nulls_bits, i);
        }
    }

    let start = payload.len();
    payload.resize(start + BLOCK_HEADER_LEN, 0);
    for &dt in &col_types {
        dt.encode(payload);
    }
    payload.extend_from_slice(&nullable_bits);
    payload.extend_from_slice(&has_nulls_bits);

    if let Some(k) = keys {
        for &off in &k.offsets {
            payload.extend_from_slice(&off.to_le_bytes());
        }
        payload.extend_from_slice(&k.bytes);
    }

    for (i, &dt) in col_types.iter().enumerate() {
        let col = batch.batch.column(i);
        if get_bit(&has_nulls_bits, i) {
            let nulls = col
                .nulls()
                .expect("column with null_count > 0 must have NullBuffer");
            encode_boolean_buffer(nulls.inner(), payload);
        }
        encode_column_data(col.as_ref(), dt, payload)?;
    }

    if let Some(weights) = &batch.weights {
        for &w in weights.values().iter() {
            payload.extend_from_slice(&w.to_le_bytes());
        }
    }

    let payload_len = u32::try_from(payload.len() - start - BLOCK_HEADER_LEN)
        .map_err(|_| Error::Unsupported("ColumnarBlock payload exceeds u32::MAX".into()))?;

    // Assemble the CRC-covered header fields first: the checksum covers them *and* the payload,
    // so a flipped `row_count`/`col_count`/`flags`/`payload_len` bit cannot pass validation
    // (F-010). The magic is excluded because it is checked by direct comparison before the
    // checksum is ever read.
    let mut covered_header = [0u8; BLOCK_CRC_HEADER_LEN];
    covered_header[0..4].copy_from_slice(&row_count_u32.to_le_bytes());
    covered_header[4..8].copy_from_slice(&col_count_u32.to_le_bytes());
    covered_header[8..12].copy_from_slice(&flags.to_le_bytes());
    covered_header[12..16].copy_from_slice(&payload_len.to_le_bytes());
    let checksum = block_crc(&covered_header, &payload[start + BLOCK_HEADER_LEN..]);

    payload[start..start + 4].copy_from_slice(&BLOCK_MAGIC);
    payload[start + 4..start + 20].copy_from_slice(&covered_header);
    payload[start + 20..start + BLOCK_HEADER_LEN].copy_from_slice(&checksum.to_le_bytes());
    Ok(())
}

/// Decode a keyless `ColumnarBlock` into an `ExecBatch`.
///
/// Rejects `FLAG_HAS_KEYS` so CDC readers never silently drop keys from a `.run`/`.spine` block.
pub fn decode_exec_batch(
    input: &mut &[u8],
    expected_schema: Option<&SchemaRef>,
) -> Result<ExecBatch> {
    let (batch, _keys) = decode_exec_batch_inner(input, expected_schema, None, false)?;
    Ok(batch)
}

/// Decode a keyless `ColumnarBlock` using optional positional column names (falling back to `c{i}`
/// if a column name is unavailable, e.g. after `DROP TABLE`).
pub fn decode_exec_batch_with_names(
    input: &mut &[u8],
    col_names: Option<&[String]>,
) -> Result<ExecBatch> {
    let (batch, _keys) = decode_exec_batch_inner(input, None, col_names, false)?;
    Ok(batch)
}

/// Decode a `ColumnarBlock` (keyed or keyless) used by `.run` and `.spine` run files.
pub fn decode_keyed_exec_batch(
    input: &mut &[u8],
    expected_schema: Option<&SchemaRef>,
) -> Result<(ExecBatch, Option<EncodedKeys>)> {
    decode_exec_batch_inner(input, expected_schema, None, true)
}

fn decode_exec_batch_inner(
    input: &mut &[u8],
    expected_schema: Option<&SchemaRef>,
    col_names: Option<&[String]>,
    allow_keys: bool,
) -> Result<(ExecBatch, Option<EncodedKeys>)> {
    let magic = read_slice(input, 4)?;
    if magic != BLOCK_MAGIC {
        return Err(Error::InvalidSchema(format!(
            "invalid ColumnarBlock magic: {magic:?}"
        )));
    }
    // Keep the covered header bytes verbatim so the CRC is checked over exactly what the encoder
    // hashed, before any of these fields is trusted.
    let covered_header: [u8; BLOCK_CRC_HEADER_LEN] = read_slice(input, BLOCK_CRC_HEADER_LEN)?
        .try_into()
        .expect("read_slice returned the requested length");
    let row_count = u32::from_le_bytes(covered_header[0..4].try_into().unwrap()) as usize;
    let col_count = u32::from_le_bytes(covered_header[4..8].try_into().unwrap()) as usize;
    let flags = u32::from_le_bytes(covered_header[8..12].try_into().unwrap());
    let payload_len = u32::from_le_bytes(covered_header[12..16].try_into().unwrap()) as usize;
    let expected_crc = read_u32(input)?;
    let payload_slice = read_slice(input, payload_len)?;
    let actual_crc = block_crc(&covered_header, payload_slice);
    if actual_crc != expected_crc {
        return Err(Error::InvalidSchema(format!(
            "ColumnarBlock CRC32C mismatch (expected 0x{expected_crc:08x}, got 0x{actual_crc:08x})"
        )));
    }

    // Flags are only interpreted once the CRC has vouched for them.
    let unknown_flags = flags & !(FLAG_HAS_WEIGHTS | FLAG_HAS_KEYS);
    if unknown_flags != 0 {
        return Err(Error::InvalidSchema(format!(
            "unknown ColumnarBlock flags: 0x{unknown_flags:x}"
        )));
    }
    let has_keys = (flags & FLAG_HAS_KEYS) != 0;
    if has_keys && !allow_keys {
        return Err(Error::InvalidSchema(
            "ColumnarBlock sets FLAG_HAS_KEYS, which is disallowed in keyless CDC frames".into(),
        ));
    }

    // Bound the untrusted counts against the payload before reserving anything sized by them.
    if col_count > payload_slice.len() {
        return Err(Error::InvalidSchema(format!(
            "ColumnarBlock col_count {col_count} exceeds the {}-byte payload",
            payload_slice.len()
        )));
    }
    if let Some(schema) = expected_schema
        && schema.fields().len() != col_count
    {
        return Err(Error::InvalidSchema(format!(
            "ColumnarBlock col_count {col_count} != expected {}",
            schema.fields().len()
        )));
    }

    let mut cur = payload_slice;
    let mut col_types = Vec::with_capacity(col_count);
    for _ in 0..col_count {
        let dt = DataType::decode(&mut cur)?;
        col_types.push(dt);
    }
    let col_mask_bytes = bit_bytes(col_count);
    let nullable_bits = read_slice(&mut cur, col_mask_bytes)?;
    let has_nulls_bits = read_slice(&mut cur, col_mask_bytes)?;

    let decoded_keys = if has_keys {
        let key_offsets = read_offsets(&mut cur, row_count)?;
        let total_key_bytes = *key_offsets.last().unwrap() as usize;
        let key_bytes = read_slice(&mut cur, total_key_bytes)?.to_vec();
        Some(EncodedKeys {
            offsets: key_offsets,
            bytes: key_bytes,
        })
    } else {
        None
    };

    let schema = if let Some(exp) = expected_schema {
        for (i, field) in exp.fields().iter().enumerate() {
            let exp_dt = arrow_type_to_fdb(field.data_type())?;
            if exp_dt != col_types[i] {
                return Err(Error::InvalidSchema(format!(
                    "ColumnarBlock col {i} type {:?} != expected {:?}",
                    col_types[i], exp_dt
                )));
            }
        }
        Arc::clone(exp)
    } else {
        let mut fields = Vec::with_capacity(col_count);
        for (i, &dt) in col_types.iter().enumerate() {
            let name = col_names
                .and_then(|names| names.get(i))
                .cloned()
                .unwrap_or_else(|| format!("c{i}"));
            let nullable = get_bit(nullable_bits, i) || get_bit(has_nulls_bits, i);
            fields.push(Field::new(name, dt.to_arrow_type(), nullable));
        }
        Arc::new(Schema::new(fields))
    };

    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(col_count);
    for (i, &dt) in col_types.iter().enumerate() {
        let nulls = if get_bit(has_nulls_bits, i) {
            let nb = read_slice(&mut cur, bit_bytes(row_count))?;
            Some(decode_null_buffer(nb, row_count))
        } else {
            None
        };
        arrays.push(decode_column_data(&mut cur, dt, row_count, nulls)?);
    }

    let weights = if (flags & FLAG_HAS_WEIGHTS) != 0 {
        // Unlike the column paths there is no preceding `read_slice` to bound this: the 8 bytes
        // per weight are consumed inside the loop, i.e. after the allocation.
        if row_count > cur.len() / 8 {
            return Err(Error::InvalidSchema(format!(
                "ColumnarBlock row_count {row_count} exceeds the {} weight bytes available",
                cur.len()
            )));
        }
        let mut ws = Vec::with_capacity(row_count);
        for _ in 0..row_count {
            ws.push(read_i64(&mut cur)?);
        }
        Some(Int64Array::from(ws))
    } else {
        None
    };

    if !cur.is_empty() {
        return Err(Error::InvalidSchema(format!(
            "ColumnarBlock has {} trailing unread bytes",
            cur.len()
        )));
    }

    let rb = if col_count == 0 {
        zero_col_record_batch(schema, row_count)?
    } else {
        let options = RecordBatchOptions::new().with_row_count(Some(row_count));
        RecordBatch::try_new_with_options(schema, arrays, &options)?
    };
    let batch = match weights {
        Some(w) => ExecBatch::with_weights(rb, w)?,
        None => ExecBatch::new(rb),
    };
    Ok((batch, decoded_keys))
}

fn read_offsets(input: &mut &[u8], row_count: usize) -> Result<Vec<u32>> {
    let count = row_count
        .checked_add(1)
        .ok_or_else(|| Error::InvalidSchema("offset count overflow".into()))?;
    // Each offset is a `u32` read inside the loop below, so bound the count first.
    if count > input.len() / 4 {
        return Err(Error::InvalidSchema(format!(
            "ColumnarBlock offset count {count} exceeds the {} bytes available",
            input.len()
        )));
    }
    let mut offsets = Vec::with_capacity(count);
    for _ in 0..count {
        offsets.push(read_u32(input)?);
    }
    validate_offsets(&offsets)?;
    Ok(offsets)
}

fn validate_offsets(offsets: &[u32]) -> Result<()> {
    if offsets.first() != Some(&0) {
        return Err(Error::InvalidSchema(
            "ColumnarBlock first offset must be 0".into(),
        ));
    }
    if let Some(pair) = offsets.windows(2).find(|pair| pair[0] > pair[1]) {
        return Err(Error::InvalidSchema(format!(
            "ColumnarBlock offsets not monotonic: {} < {}",
            pair[1], pair[0]
        )));
    }
    Ok(())
}

/// Refuse to encode a delta without weights or with a weight of 0.
///
/// Enforced here, not only in [`decode_zset_block`]: a 0-weight row is not a Z-set member, and
/// letting one be *written* produces a durable frame that every reader rejects forever --
/// poisoning the stream from that point instead of failing the offending commit (F-028). The
/// decode-side check stays as defence in depth against a foreign or corrupted producer.
pub(crate) fn check_weights(delta: &ExecBatch) -> Result<()> {
    let Some(weights) = delta.weights.as_ref() else {
        return Err(Error::InvalidSchema(
            "a Z-set delta must carry explicit weights".into(),
        ));
    };
    if let Some(row) = weights.values().iter().position(|&w| w == 0) {
        return Err(Error::InvalidSchema(format!(
            "row {row} has weight 0; a Z-set delta must not carry zero-weight rows"
        )));
    }
    Ok(())
}

/// Decode a block that must have weights, none of them 0.
pub(crate) fn decode_zset_block(
    input: &mut &[u8],
    col_names: Option<&[String]>,
) -> Result<ExecBatch> {
    let delta = decode_exec_batch_with_names(input, col_names)?;
    let weights = delta
        .weights_slice()
        .ok_or_else(|| Error::InvalidSchema("Z-set delta missing HAS_WEIGHTS flag".into()))?;
    if weights.contains(&0) {
        return Err(Error::InvalidSchema(
            "Z-set delta contains zero-weight row".into(),
        ));
    }
    Ok(delta)
}

/// Encode a single [`CdcEntry`] (`ZSetDelta` or `Ddl`) into `out`.
pub fn encode_cdc_entry(entry: &CdcEntry, out: &mut Vec<u8>) -> Result<()> {
    match entry {
        CdcEntry::ZSetDelta {
            table_id,
            schema_version,
            delta,
        } => {
            check_weights(delta)?;
            out.push(ENTRY_TAG_ZSET_DELTA);
            out.extend_from_slice(&table_id.0.to_le_bytes());
            out.extend_from_slice(&schema_version.to_le_bytes());
            encode_exec_batch(delta, out)
        }
        CdcEntry::Ddl(ddl) => {
            out.push(ENTRY_TAG_DDL);
            encode_cdc_ddl(ddl, out)
        }
        CdcEntry::ViewZSetDelta { .. } => Err(Error::Unsupported(
            "CdcEntry::ViewZSetDelta cannot be encoded into base-table .clog segments".into(),
        )),
    }
}

/// Encode a [`CdcDdlEvent`] into `out`.
pub fn encode_cdc_ddl(ddl: &CdcDdlEvent, out: &mut Vec<u8>) -> Result<()> {
    match ddl {
        CdcDdlEvent::CreateTable {
            table_id,
            schema,
            primary_key,
        } => {
            out.push(DDL_TAG_CREATE_TABLE);
            out.extend_from_slice(&table_id.0.to_le_bytes());
            schema.encode(out);
            encode_key_columns(primary_key, out);
            Ok(())
        }
        CdcDdlEvent::AddColumn {
            table_id,
            schema_version,
            column,
        } => {
            out.push(DDL_TAG_ADD_COLUMN);
            out.extend_from_slice(&table_id.0.to_le_bytes());
            out.extend_from_slice(&schema_version.to_le_bytes());
            column.encode(out);
            Ok(())
        }
        CdcDdlEvent::RenameTable {
            table_id,
            schema_version,
            old_name,
            new_name,
        } => {
            out.push(DDL_TAG_RENAME_TABLE);
            out.extend_from_slice(&table_id.0.to_le_bytes());
            out.extend_from_slice(&schema_version.to_le_bytes());
            crate::types::encode_str(old_name, out);
            crate::types::encode_str(new_name, out);
            Ok(())
        }
        CdcDdlEvent::DropTable { table_id } => {
            out.push(DDL_TAG_DROP_TABLE);
            out.extend_from_slice(&table_id.0.to_le_bytes());
            Ok(())
        }
    }
}

/// Decode a [`CdcDdlEvent`] from `input`.
pub fn decode_cdc_ddl(input: &mut &[u8]) -> Result<CdcDdlEvent> {
    let tag = read_u8(input)?;
    match tag {
        DDL_TAG_CREATE_TABLE => {
            let table_id = TableId(read_u32(input)?);
            let schema = TableSchema::decode(input)?;
            let primary_key = decode_key_columns(input, &schema.columns)?;
            Ok(CdcDdlEvent::CreateTable {
                table_id,
                schema,
                primary_key,
            })
        }
        DDL_TAG_ADD_COLUMN => {
            let table_id = TableId(read_u32(input)?);
            let schema_version = read_u32(input)?;
            let column = ColumnDef::decode(input)?;
            Ok(CdcDdlEvent::AddColumn {
                table_id,
                schema_version,
                column,
            })
        }
        DDL_TAG_RENAME_TABLE => Ok(CdcDdlEvent::RenameTable {
            table_id: TableId(read_u32(input)?),
            schema_version: read_u32(input)?,
            old_name: crate::types::decode_str(input)?,
            new_name: crate::types::decode_str(input)?,
        }),
        DDL_TAG_DROP_TABLE => {
            let table_id = TableId(read_u32(input)?);
            Ok(CdcDdlEvent::DropTable { table_id })
        }
        other => Err(Error::InvalidSchema(format!(
            "unknown CdcDdlEvent tag {other}"
        ))),
    }
}

/// Decode a single [`CdcEntry`] from `input`, optionally resolving column names for
/// `(table_id, schema_version)` via `name_resolver`.
pub fn decode_cdc_entry<F>(input: &mut &[u8], mut name_resolver: F) -> Result<CdcEntry>
where
    F: FnMut(TableId, u32) -> Option<Vec<String>>,
{
    let tag = read_u8(input)?;
    match tag {
        ENTRY_TAG_ZSET_DELTA => {
            let table_id = TableId(read_u32(input)?);
            let schema_version = read_u32(input)?;
            let names = name_resolver(table_id, schema_version);
            let delta = decode_zset_block(input, names.as_deref())?;
            Ok(CdcEntry::ZSetDelta {
                table_id,
                schema_version,
                delta,
            })
        }
        ENTRY_TAG_DDL => Ok(CdcEntry::Ddl(decode_cdc_ddl(input)?)),
        other => Err(Error::InvalidSchema(format!(
            "unknown CdcEntry tag {other}"
        ))),
    }
}

/// Assemble a `.clog` frame payload from one or more pre-encoded `CdcEntry` byte buffers.
///
/// Used identically on both the live commit path (from `LogicalDeltaChunk` payloads) and
/// during WAL crash-recovery tail projection.
pub fn pack_frame_entries(encoded_entries: &[Vec<u8>]) -> Result<Vec<u8>> {
    let count = u32::try_from(encoded_entries.len())
        .map_err(|_| Error::Unsupported("CDC frame entry count exceeds u32::MAX".into()))?;
    let total_len: usize = 4 + encoded_entries.iter().map(Vec::len).sum::<usize>();
    let mut out = Vec::with_capacity(total_len);
    out.extend_from_slice(&count.to_le_bytes());
    for entry in encoded_entries {
        out.extend_from_slice(entry);
    }
    Ok(out)
}

/// Inspect one encoded `CdcEntry` at the start of `input` without decoding Arrow columns,
/// returning `(table_id, raw_entry_slice)` and advancing `input` past the entry.
fn split_raw_cdc_entry<'a>(input: &mut &'a [u8]) -> Result<(TableId, &'a [u8])> {
    let start = *input;
    let tag = read_u8(input)?;
    let table_id = match tag {
        ENTRY_TAG_ZSET_DELTA => {
            let tid = TableId(read_u32(input)?);
            let _schema_version = read_u32(input)?;
            let (block_len, _) = decoded_columnar_block_bound(input)?;
            let _ = read_slice(input, block_len)?;
            tid
        }
        ENTRY_TAG_DDL => decode_cdc_ddl(input)?.table_id(),
        other => {
            return Err(Error::InvalidSchema(format!(
                "unknown CdcEntry tag {other}"
            )));
        }
    };
    let consumed = start.len() - input.len();
    Ok((table_id, &start[..consumed]))
}

/// Merge `(TableId, bytes)` totals from `add` into sorted-unique `dst`.
pub(crate) fn merge_table_bytes(dst: &mut Vec<(TableId, u64)>, add: &[(TableId, u64)]) {
    for &(tid, bytes) in add {
        if bytes == 0 {
            continue;
        }
        match dst.binary_search_by_key(&tid, |&(id, _)| id) {
            Ok(idx) => dst[idx].1 = dst[idx].1.saturating_add(bytes),
            Err(idx) => dst.insert(idx, (tid, bytes)),
        }
    }
}

/// Compute sorted unique `(TableId, encoded_entry_bytes)` for a packed CDC frame payload without
/// decoding Arrow columns.
pub(crate) fn frame_table_bytes(payload: &[u8]) -> Result<Vec<(TableId, u64)>> {
    let mut cur = payload;
    let count = read_u32(&mut cur)? as usize;
    let mut totals: Vec<(TableId, u64)> = Vec::new();
    for _ in 0..count {
        let (tid, raw) = split_raw_cdc_entry(&mut cur)?;
        merge_table_bytes(&mut totals, &[(tid, raw.len() as u64)]);
    }
    if !cur.is_empty() {
        return Err(Error::InvalidSchema(format!(
            "CDC frame payload has {} trailing bytes",
            cur.len()
        )));
    }
    Ok(totals)
}

/// Filtered frame payload alongside its recomputed sorted per-table byte attribution.
pub(crate) type FilteredFramePayload = (Vec<u8>, Vec<(TableId, u64)>);

/// Strip entries whose `TableId` does not satisfy `keep_table` directly on raw encoded entry
/// boundaries (zero Arrow decode/re-encode). Returns `Ok(None)` if no entries remain.
pub(crate) fn filter_frame_payload(
    payload: &[u8],
    mut keep_table: impl FnMut(TableId) -> bool,
) -> Result<Option<FilteredFramePayload>> {
    let mut cur = payload;
    let count = read_u32(&mut cur)? as usize;
    let mut kept_entries: Vec<&[u8]> = Vec::new();
    let mut totals: Vec<(TableId, u64)> = Vec::new();
    for _ in 0..count {
        let (tid, raw) = split_raw_cdc_entry(&mut cur)?;
        if keep_table(tid) {
            kept_entries.push(raw);
            merge_table_bytes(&mut totals, &[(tid, raw.len() as u64)]);
        }
    }
    if !cur.is_empty() {
        return Err(Error::InvalidSchema(format!(
            "CDC frame payload has {} trailing bytes",
            cur.len()
        )));
    }
    if kept_entries.is_empty() {
        return Ok(None);
    }
    let kept_count = u32::try_from(kept_entries.len())
        .map_err(|_| Error::Unsupported("CDC frame entry count exceeds u32::MAX".into()))?;
    let total_len: usize = 4 + kept_entries.iter().map(|s| s.len()).sum::<usize>();
    let mut out = Vec::with_capacity(total_len);
    out.extend_from_slice(&kept_count.to_le_bytes());
    for entry in kept_entries {
        out.extend_from_slice(entry);
    }
    Ok(Some((out, totals)))
}

/// Compute a conservative upper bound on the decoded Arrow `ExecBatch` memory bytes for the
/// `ColumnarBlock` at the start of `input` without decoding or allocating its columns.
pub(crate) fn decoded_columnar_block_bound(input: &[u8]) -> Result<(usize, usize)> {
    if input.len() < BLOCK_HEADER_LEN {
        return Err(Error::InvalidSchema(
            "truncated ColumnarBlock header".into(),
        ));
    }
    if input[0..4] != BLOCK_MAGIC {
        return Err(Error::InvalidSchema("invalid ColumnarBlock magic".into()));
    }
    let row_count = u32::from_le_bytes(input[4..8].try_into().unwrap()) as usize;
    let col_count = u32::from_le_bytes(input[8..12].try_into().unwrap()) as usize;
    let flags = u32::from_le_bytes(input[12..16].try_into().unwrap());
    let payload_len = u32::from_le_bytes(input[16..20].try_into().unwrap()) as usize;
    let total_encoded = BLOCK_HEADER_LEN
        .checked_add(payload_len)
        .ok_or_else(|| Error::InvalidSchema("ColumnarBlock length overflow".into()))?;
    if input.len() < total_encoded {
        return Err(Error::InvalidSchema(
            "truncated ColumnarBlock payload".into(),
        ));
    }
    let payload = &input[BLOCK_HEADER_LEN..total_encoded];
    let mut varlen_cols = 0usize;
    let mut list_levels = 0usize;
    let mut has_list_of_views = false;
    let mut cur = payload;
    let mut parsed_all = true;
    for _ in 0..col_count {
        match DataType::decode(&mut cur) {
            Ok(DataType::VarChar | DataType::VarBytes) => {
                varlen_cols += 1;
            }
            Ok(DataType::List { elem, depth }) => {
                list_levels = list_levels.saturating_add(usize::from(depth.get()));
                if matches!(
                    elem,
                    crate::types::ScalarType::VarChar | crate::types::ScalarType::VarBytes
                ) {
                    has_list_of_views = true;
                }
            }
            Ok(_) => {}
            Err(_) => {
                parsed_all = false;
                break;
            }
        }
    }
    if !parsed_all {
        varlen_cols = col_count;
    }
    let has_weights = (flags & FLAG_HAS_WEIGHTS) != 0;
    let view_and_offset_overhead =
        varlen_cols.saturating_mul(row_count.saturating_mul(20).saturating_add(4));
    let list_view_expansion = if has_list_of_views {
        payload_len.saturating_mul(4)
    } else {
        0
    };
    let struct_and_align = col_count
        .saturating_add(list_levels)
        .saturating_add(usize::from(has_weights))
        .saturating_mul(512);
    let zero_col = if col_count == 0 && row_count > 0 {
        row_count.saturating_mul(8).max(64)
    } else {
        0
    };
    let bound = payload_len
        .saturating_add(view_and_offset_overhead)
        .saturating_add(list_view_expansion)
        .saturating_add(struct_and_align)
        .saturating_add(zero_col)
        .max(64);
    Ok((total_encoded, bound))
}

/// [`decoded_columnar_block_bound`] for a block from an untrusted source. First rejects counts
/// that the block cannot hold, because the bound is proportional to them.
pub(crate) fn untrusted_zset_block_bound(input: &[u8]) -> Result<(usize, usize)> {
    let mut header = read_slice(&mut &input[..], BLOCK_HEADER_LEN)?;
    read_slice(&mut header, BLOCK_MAGIC.len())?;
    let rows = read_u32(&mut header)? as usize;
    let columns = read_u32(&mut header)? as usize;
    let flags = read_u32(&mut header)?;
    let payload_len = read_u32(&mut header)? as usize;
    if flags != FLAG_HAS_WEIGHTS {
        return Err(Error::InvalidSchema(format!(
            "ColumnarBlock flags 0x{flags:x} are not those of a Z-set delta"
        )));
    }
    // Every column has a type, every row a weight and every variable-length value an offset.
    let fits = columns <= payload_len.min(usize::from(u16::MAX)) && rows <= payload_len / 8;
    let mut varlen = 0;
    let mut types = &input[BLOCK_HEADER_LEN..];
    for _ in 0..if fits { columns } else { 0 } {
        varlen += usize::from(DataType::decode(&mut types)?.is_varlen());
    }
    if !fits || varlen.saturating_mul(rows) > payload_len / 4 {
        return Err(Error::InvalidSchema(format!(
            "ColumnarBlock with {payload_len} bytes cannot hold {columns} columns and {rows} rows"
        )));
    }
    decoded_columnar_block_bound(input)
}

/// Decode [`CdcEntry`] items from a `.clog` frame payload under `reservation`, pre-admitting
/// each matching `ZSetDelta` block before decoding Arrow columns and skipping non-matching tables
/// when `table_filter` is provided.
///
/// Tracks `peak_frame_needed` (the maximum single-frame admission required against `reservation`
/// while `payload` is live) so callers can distinguish temporary contention from a permanently
/// oversized frame.
pub(crate) fn unpack_frame_entries_admitted<F>(
    payload: &[u8],
    table_filter: Option<&HashSet<TableId>>,
    reservation: &mut MemoryReservation,
    peak_frame_needed: &mut usize,
    mut name_resolver: F,
) -> Result<Vec<CdcEntry>>
where
    F: FnMut(TableId, u32) -> Option<Vec<String>>,
{
    let mut cur = payload;
    let count = read_u32(&mut cur)? as usize;
    if count > cur.len() / MIN_CDC_ENTRY_ENCODED_LEN {
        return Err(Error::InvalidSchema(format!(
            "CDC frame entry count {count} exceeds the {} bytes available",
            cur.len()
        )));
    }

    // Raw and coalesced entry vectors overlap. The group vector starts
    // with one slot and may grow geometrically while both are alive.
    let metadata = count.saturating_mul(2 * size_of::<CdcEntry>() + 2 * size_of::<ExecBatch>());
    *peak_frame_needed = (*peak_frame_needed).max(reservation.reserved().saturating_add(metadata));
    reservation.try_grow(metadata)?;
    let mut raw_entries: Vec<CdcEntry> = Vec::with_capacity(count);
    for _ in 0..count {
        let tag = read_u8(&mut cur)?;
        match tag {
            ENTRY_TAG_ZSET_DELTA => {
                let table_id = TableId(read_u32(&mut cur)?);
                let schema_version = read_u32(&mut cur)?;
                let (encoded_len, decode_bound) = decoded_columnar_block_bound(cur)?;
                if table_filter.is_some_and(|f| !f.contains(&table_id)) {
                    cur = &cur[encoded_len..];
                    continue;
                }
                let needed_now = reservation.reserved().saturating_add(decode_bound);
                *peak_frame_needed = (*peak_frame_needed).max(needed_now);
                reservation.try_grow(decode_bound)?;
                let names = name_resolver(table_id, schema_version);
                let delta = decode_zset_block(&mut cur, names.as_deref())?;
                let actual = exec_batch_memory_bytes(&delta);
                if actual < decode_bound {
                    reservation.shrink(decode_bound - actual);
                } else if actual > decode_bound {
                    let extra = actual - decode_bound;
                    *peak_frame_needed =
                        (*peak_frame_needed).max(reservation.reserved().saturating_add(extra));
                    reservation.try_grow(extra)?;
                }
                raw_entries.push(CdcEntry::ZSetDelta {
                    table_id,
                    schema_version,
                    delta,
                });
            }
            ENTRY_TAG_DDL => {
                raw_entries.push(CdcEntry::Ddl(decode_cdc_ddl(&mut cur)?));
            }
            other => {
                return Err(Error::InvalidSchema(format!(
                    "unknown CdcEntry tag {other}"
                )));
            }
        }
    }
    if !cur.is_empty() {
        return Err(Error::InvalidSchema(format!(
            "CDC frame payload has {} trailing unread bytes",
            cur.len()
        )));
    }

    // Coalesce consecutive ZSetDelta chunks from the same (table_id, schema_version) by moving
    // entries rather than cloning, pre-admitting concatenation workspace when >1 chunks merge.
    let mut entries: Vec<CdcEntry> = Vec::with_capacity(raw_entries.len());
    let mut iter = raw_entries.into_iter().peekable();
    while let Some(first) = iter.next() {
        match first {
            CdcEntry::ZSetDelta {
                table_id: tid,
                schema_version: ver,
                delta,
            } => {
                let mut group = vec![delta];
                while let Some(CdcEntry::ZSetDelta {
                    table_id: next_tid,
                    schema_version: next_ver,
                    ..
                }) = iter.peek()
                    && *next_tid == tid
                    && *next_ver == ver
                {
                    if let Some(CdcEntry::ZSetDelta { delta: d, .. }) = iter.next() {
                        group.push(d);
                    }
                }
                if group.len() == 1 {
                    entries.push(CdcEntry::ZSetDelta {
                        table_id: tid,
                        schema_version: ver,
                        delta: group.pop().unwrap(),
                    });
                } else {
                    let in_bytes: usize = group.iter().map(exec_batch_memory_bytes).sum();
                    let total_rows: usize = group.iter().map(ExecBatch::num_rows).sum();
                    let concat_est = in_bytes
                        .saturating_add(total_rows.saturating_mul(std::mem::size_of::<i64>()))
                        .saturating_add(group[0].num_columns().saturating_mul(256))
                        .max(64);
                    *peak_frame_needed =
                        (*peak_frame_needed).max(reservation.reserved().saturating_add(concat_est));
                    reservation.try_grow(concat_est)?;
                    let schema = group[0].schema();
                    let merged = ExecBatch::concat(&schema, &group)?;
                    drop(group);
                    let merged_bytes = exec_batch_memory_bytes(&merged);
                    let old_plus_est = in_bytes.saturating_add(concat_est);
                    if merged_bytes < old_plus_est {
                        reservation.shrink(old_plus_est - merged_bytes);
                    } else if merged_bytes > old_plus_est {
                        let extra = merged_bytes - old_plus_est;
                        *peak_frame_needed =
                            (*peak_frame_needed).max(reservation.reserved().saturating_add(extra));
                        reservation.try_grow(extra)?;
                    }
                    entries.push(CdcEntry::ZSetDelta {
                        table_id: tid,
                        schema_version: ver,
                        delta: merged,
                    });
                }
            }
            other => entries.push(other),
        }
    }
    Ok(entries)
}

/// Decode all [`CdcEntry`] items from a `.clog` frame payload, coalescing consecutive
/// `ZSetDelta` chunks belonging to the same `(table_id, schema_version)`.
pub fn unpack_frame_entries<F>(payload: &[u8], mut name_resolver: F) -> Result<Vec<CdcEntry>>
where
    F: FnMut(TableId, u32) -> Option<Vec<String>>,
{
    let mut cur = payload;
    let count = read_u32(&mut cur)? as usize;
    // `decode_cdc_entry` consumes its bytes inside the loop, so the count must be bounded first.
    if count > cur.len() / MIN_CDC_ENTRY_ENCODED_LEN {
        return Err(Error::InvalidSchema(format!(
            "CDC frame entry count {count} exceeds the {} bytes available",
            cur.len()
        )));
    }
    let mut raw_entries = Vec::with_capacity(count);
    for _ in 0..count {
        raw_entries.push(decode_cdc_entry(&mut cur, &mut name_resolver)?);
    }
    if !cur.is_empty() {
        return Err(Error::InvalidSchema(format!(
            "CDC frame payload has {} trailing unread bytes",
            cur.len()
        )));
    }

    // Coalesce consecutive ZSetDelta chunks from the same (table_id, schema_version).
    let mut entries: Vec<CdcEntry> = Vec::with_capacity(raw_entries.len());
    let mut iter = raw_entries.into_iter().peekable();
    while let Some(first) = iter.next() {
        match first {
            CdcEntry::ZSetDelta {
                table_id: tid,
                schema_version: ver,
                delta,
            } => {
                let mut group = vec![delta];
                while let Some(CdcEntry::ZSetDelta {
                    table_id: next_tid,
                    schema_version: next_ver,
                    ..
                }) = iter.peek()
                    && *next_tid == tid
                    && *next_ver == ver
                {
                    if let Some(CdcEntry::ZSetDelta { delta: d, .. }) = iter.next() {
                        group.push(d);
                    }
                }
                if group.len() == 1 {
                    entries.push(CdcEntry::ZSetDelta {
                        table_id: tid,
                        schema_version: ver,
                        delta: group.pop().unwrap(),
                    });
                } else {
                    let schema = group[0].schema();
                    let merged = ExecBatch::concat(&schema, &group)?;
                    entries.push(CdcEntry::ZSetDelta {
                        table_id: tid,
                        schema_version: ver,
                        delta: merged,
                    });
                }
            }
            other => entries.push(other),
        }
    }
    Ok(entries)
}

/// Normalize a historical `ZSetDelta` recorded under `recorded_schema` to a newer
/// `target_schema` (after `ALTER TABLE ADD COLUMN`) by appending constant default-value
/// columns in $O(1)$ per added column.
///
/// `recorded_schema` is what the delta was encoded with — `CdcEntry::ZSetDelta::schema_version`
/// identifies it — and `target_schema` is the shape the consumer wants. The shared prefix must
/// agree on **column name and type**, not merely on Arrow data type: without the recorded
/// schema this function could only normalize positionally, and would silently relabel columns
/// (adopting the target's names wholesale) if the two orders ever diverged.
///
/// Deliberately has no caller inside this crate. The target schema is inherently the
/// *consumer's* choice — a `CdcReader` decodes to whatever each frame recorded and has no target
/// to normalize toward — so this is a library function consumers call, not a read-path step.
pub fn normalize_delta_to_schema(
    delta: ExecBatch,
    recorded_schema: &TableSchema,
    target_schema: &TableSchema,
) -> Result<ExecBatch> {
    let cur_cols = delta.num_columns();
    let recorded_cols = recorded_schema.columns.len();
    if cur_cols != recorded_cols {
        return Err(Error::InvalidSchema(format!(
            "delta has {cur_cols} columns but its recorded schema '{}' declares {recorded_cols}",
            recorded_schema.name
        )));
    }
    let target_cols = target_schema.columns.len();
    if recorded_cols > target_cols {
        return Err(Error::InvalidSchema(format!(
            "cannot normalize delta with {recorded_cols} columns to narrower schema with {target_cols} columns"
        )));
    }
    // The shared prefix must be the *same columns*, by name and type. A rename or a reorder is
    // not a normalizable evolution: padding on top of it would hand the consumer data from one
    // column under another column's name.
    for i in 0..recorded_cols {
        let recorded = &recorded_schema.columns[i];
        let target = &target_schema.columns[i];
        if recorded.name != target.name || recorded.data_type != target.data_type {
            return Err(Error::InvalidSchema(format!(
                "schema mismatch normalizing column {i}: recorded '{}' {:?}, target '{}' {:?}",
                recorded.name, recorded.data_type, target.name, target.data_type
            )));
        }
    }
    let row_count = delta.num_rows();
    let target_arrow = target_schema.to_arrow_schema(None, false);
    let recorded_arrow = recorded_schema.to_arrow_schema(None, false);
    // ...and the delta's own Arrow types must match the schema it claims to have been recorded
    // under, so a mislabelled `schema_version` cannot slip through the prefix check above.
    for i in 0..cur_cols {
        let actual_dt = delta.batch.schema_ref().field(i).data_type();
        let expected_dt = recorded_arrow.field(i).data_type();
        if actual_dt != expected_dt {
            return Err(Error::InvalidSchema(format!(
                "schema mismatch normalizing column {i}: delta has {actual_dt}, recorded schema expects {expected_dt}"
            )));
        }
    }
    if cur_cols == target_cols && delta.batch.schema_ref() == &target_arrow {
        return Ok(delta);
    }

    let mut columns: Vec<ArrayRef> = delta.batch.columns().to_vec();
    for col_def in &target_schema.columns[cur_cols..target_cols] {
        // A NOT NULL column added without a default cannot be materialized for rows that
        // predate it. `Database::add_column` rejects this, so reaching it means the target
        // schema did not come from this engine.
        if col_def.default.is_none() && !col_def.nullable && row_count > 0 {
            return Err(Error::InvalidSchema(format!(
                "cannot normalize {row_count} historical rows to target column '{}': it is NOT \
                 NULL with no default",
                col_def.name
            )));
        }
        let default_val = col_def.default.as_ref().unwrap_or(&Value::Null);
        columns.push(value_to_array(default_val, col_def.data_type, row_count)?);
    }
    let options = RecordBatchOptions::new().with_row_count(Some(row_count));
    let rb = RecordBatch::try_new_with_options(target_arrow, columns, &options)?;
    match delta.weights {
        Some(w) => ExecBatch::with_weights(rb, w),
        None => Ok(ExecBatch::new(rb)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::batch::rows_to_record_batch;

    /// Assemble a `ColumnarBlock` with attacker-chosen counts and a *correct* CRC -- over the
    /// covered header **and** the payload, as `encode_exec_batch` now does -- so the crafted
    /// counts actually reach the allocations behind the checksum gate.
    fn crafted_block(row_count: u32, col_count: u32, flags: u32, payload: &[u8]) -> Vec<u8> {
        let mut covered_header = [0u8; BLOCK_CRC_HEADER_LEN];
        covered_header[0..4].copy_from_slice(&row_count.to_le_bytes());
        covered_header[4..8].copy_from_slice(&col_count.to_le_bytes());
        covered_header[8..12].copy_from_slice(&flags.to_le_bytes());
        covered_header[12..16].copy_from_slice(&(payload.len() as u32).to_le_bytes());

        let mut out = Vec::new();
        out.extend_from_slice(&BLOCK_MAGIC);
        out.extend_from_slice(&covered_header);
        out.extend_from_slice(&block_crc(&covered_header, payload).to_le_bytes());
        out.extend_from_slice(payload);
        out
    }

    /// Regression for F-011: counts read straight off disk were used to size allocations before
    /// any check that the remaining bytes could hold that many elements, so a `u32::MAX` count
    /// requested tens of GiB and *aborted the process* instead of returning `Err`. Each crafted
    /// input below carries a valid CRC, so it reaches the allocation the way a real crafted file
    /// would.
    #[test]
    fn columnar_block_counts_are_bounded_by_the_payload_before_allocating() {
        // `col_count` sizes `col_types`, `fields` and `arrays`; each column costs at least its
        // one-byte type tag in the payload.
        let block = crafted_block(0, u32::MAX, 0, &[1u8; 8]);
        match decode_exec_batch_with_names(&mut block.as_slice(), None) {
            Err(Error::InvalidSchema(msg)) => {
                assert!(msg.contains("col_count 4294967295"), "{msg}");
                assert!(msg.contains("8-byte payload"), "{msg}");
            }
            other => panic!("expected a bounded col_count error, got {other:?}"),
        }

        // `row_count` sizes the weights vector, which -- unlike every column path -- has no
        // preceding `read_slice` to bound it: the 8 bytes per weight are read inside the loop.
        let block = crafted_block(u32::MAX, 0, FLAG_HAS_WEIGHTS, &[]);
        match decode_exec_batch_with_names(&mut block.as_slice(), None) {
            Err(Error::InvalidSchema(msg)) => {
                assert!(msg.contains("row_count 4294967295"), "{msg}");
                assert!(msg.contains("weight bytes"), "{msg}");
            }
            other => panic!("expected a bounded weights row_count error, got {other:?}"),
        }

        // A VarChar column reaches `read_offsets`, whose `u32` offsets are also read in-loop.
        let mut payload = Vec::new();
        DataType::VarChar.encode(&mut payload);
        payload.extend_from_slice(&[0u8; 2]); // nullable + has_nulls masks for 1 column
        let block = crafted_block(u32::MAX - 1, 1, 0, &payload);
        match decode_exec_batch_with_names(&mut block.as_slice(), None) {
            Err(Error::InvalidSchema(msg)) => {
                assert!(msg.contains("offset count 4294967295"), "{msg}");
            }
            other => panic!("expected a bounded offset count error, got {other:?}"),
        }
    }

    /// Rows of views have a tag of their own in frames for other processes. A `.clog` file with
    /// that tag is damaged.
    #[test]
    fn clog_decoders_refuse_the_tag_of_view_rows() {
        let mut entry = vec![ENTRY_TAG_VIEW_ROWS];
        entry.extend_from_slice(&7u32.to_le_bytes());
        encode_exec_batch(&weighted_batch(&[1], vec![1]), &mut entry).unwrap();
        let refused = |result: Result<()>| {
            let err = result.unwrap_err().to_string();
            assert!(err.contains("tag 3"), "{err}");
        };
        refused(decode_cdc_entry(&mut &entry[..], |_, _| None).map(drop));
        let payload = pack_frame_entries(&[entry]).unwrap();
        refused(unpack_frame_entries(&payload, |_, _| None).map(drop));
        refused(frame_table_bytes(&payload).map(drop));
    }

    /// Companion to the above for the frame-level entry count, which has no CRC of its own (the
    /// `.clog` frame CRC sits one layer out) and so is directly attacker-controlled.
    #[test]
    fn frame_entry_count_is_bounded_by_the_payload_before_allocating() {
        let mut payload = u32::MAX.to_le_bytes().to_vec();
        payload.extend_from_slice(&[0u8; 16]);
        match unpack_frame_entries(&payload, |_, _| None) {
            Err(Error::InvalidSchema(msg)) => {
                assert!(msg.contains("entry count 4294967295"), "{msg}");
                assert!(msg.contains("16 bytes"), "{msg}");
            }
            other => panic!("expected a bounded entry count error, got {other:?}"),
        }

        // The bound must not reject a legitimate frame: `MIN_CDC_ENTRY_ENCODED_LEN` is a true
        // lower bound, so a real single-entry frame still decodes.
        let mut entry = Vec::new();
        encode_cdc_entry(
            &CdcEntry::Ddl(CdcDdlEvent::DropTable {
                table_id: TableId(3),
            }),
            &mut entry,
        )
        .unwrap();
        let frame = pack_frame_entries(std::slice::from_ref(&entry)).unwrap();
        assert_eq!(unpack_frame_entries(&frame, |_, _| None).unwrap().len(), 1);
    }

    fn full_schema() -> TableSchema {
        TableSchema {
            table_id: TableId(7),
            name: "all_types".into(),
            version: 1,
            columns: vec![
                ColumnDef::new("b", DataType::Bool, true),
                ColumnDef::new("i32", DataType::Int32, true),
                ColumnDef::new("i64", DataType::Int64, false),
                ColumnDef::new("u64", DataType::UInt64, true),
                ColumnDef::new("f32", DataType::Float32, true),
                ColumnDef::new("f64", DataType::Float64, true),
                ColumnDef::new("ts", DataType::Timestamp, true),
                ColumnDef::new("s", DataType::VarChar, true),
                ColumnDef::new("bin", DataType::VarBytes, true),
            ],
        }
    }

    #[test]
    fn columnar_block_roundtrip_all_types_nulls_floats_and_weights() {
        let schema = full_schema();
        let arrow_schema = schema.to_arrow_schema(None, false);
        let rows = vec![
            vec![
                Value::Bool(true),
                Value::Int32(-42),
                Value::Int64(i64::MIN),
                Value::UInt64(u64::MAX),
                Value::Float32(-0.0),
                Value::Float64(f64::NAN),
                Value::Timestamp(1_700_000_000_000_000),
                Value::VarChar("hello 🌍".into()),
                Value::VarBytes(vec![0, 1, 2, 255]),
            ],
            vec![
                Value::Null,
                Value::Null,
                Value::Int64(99),
                Value::Null,
                Value::Float32(0.0),
                Value::Float64(-0.0),
                Value::Null,
                Value::Null,
                Value::Null,
            ],
            vec![
                Value::Bool(false),
                Value::Int32(7),
                Value::Int64(i64::MAX),
                Value::UInt64(0),
                Value::Float32(3.5),
                Value::Float64(f64::INFINITY),
                Value::Timestamp(-10),
                Value::VarChar("x".repeat(4096)),
                Value::VarBytes(vec![0xAB; 5000]),
            ],
        ];
        let rb = rows_to_record_batch(&arrow_schema, &rows).unwrap();
        let eb = ExecBatch::with_weights(rb, Int64Array::from(vec![1, -1, 5])).unwrap();

        let mut buf = Vec::new();
        encode_exec_batch(&eb, &mut buf).unwrap();

        // Decode with expected schema
        let mut slice = buf.as_slice();
        let decoded = decode_exec_batch(&mut slice, Some(&arrow_schema)).unwrap();
        assert!(slice.is_empty());
        assert_eq!(decoded.num_rows(), 3);
        assert_eq!(decoded.weights_slice(), Some(&[1i64, -1, 5][..]));
        // Preserve exact IEEE-754 bit patterns (-0.0 vs +0.0, NaN)
        let f32_col = decoded
            .batch
            .column(4)
            .as_any()
            .downcast_ref::<Float32Array>()
            .unwrap();
        assert_eq!(f32_col.value(0).to_bits(), (-0.0f32).to_bits());
        assert_eq!(f32_col.value(1).to_bits(), 0.0f32.to_bits());
        let f64_col = decoded
            .batch
            .column(5)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert!(f64_col.value(0).is_nan());
        assert_eq!(f64_col.value(1).to_bits(), (-0.0f64).to_bits());

        // Self-describing decode (None schema, e.g., post-DROP TABLE)
        let mut slice2 = buf.as_slice();
        let self_desc = decode_exec_batch(&mut slice2, None).unwrap();
        assert_eq!(self_desc.num_rows(), 3);
        assert_eq!(self_desc.batch.schema().field(0).name(), "c0");
        assert_eq!(self_desc.weights_slice(), Some(&[1i64, -1, 5][..]));

        // Corrupt a single payload byte -> CRC mismatch
        let mut bad = buf.clone();
        *bad.last_mut().unwrap() ^= 0x01;
        let mut bad_slice = bad.as_slice();
        assert!(decode_exec_batch(&mut bad_slice, None).is_err());
    }

    /// A decoded run or CDC block owns its buffers, because the packed layout is unaligned. Every
    /// later reader shares them: clones and slices copy no values, validity, payload or weights.
    #[test]
    fn a_decoded_block_is_independent_of_its_input_and_shared_by_its_readers() {
        let text = |i: i64| Value::VarChar(format!("a payload past the inline limit {i}"));
        let rows: Vec<Vec<Value>> = (0..40i64)
            .map(|i| match i % 3 {
                0 => vec![Value::Null, text(i)],
                _ => vec![Value::Int64(i), text(i)],
            })
            .collect();
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", arrow_schema::DataType::Int64, true),
            Field::new("s", arrow_schema::DataType::Utf8View, true),
        ]));
        let batch = rows_to_record_batch(&schema, &rows).unwrap();
        let weights = Int64Array::from_iter_values(1..=40);
        let batch = ExecBatch::with_weights(batch, weights).unwrap();
        let mut bytes = Vec::new();
        encode_exec_batch(&batch, &mut bytes).unwrap();
        let decoded = decode_exec_batch(&mut bytes.as_slice(), None).unwrap();
        bytes.fill(0xFF);
        assert_eq!(decoded.weights, batch.weights);
        for (got, want) in decoded.batch.columns().iter().zip(batch.batch.columns()) {
            assert_eq!(got, want);
        }

        let buffers = |batch: &ExecBatch| {
            let keys = batch.batch.column(0).as_any().downcast_ref::<Int64Array>();
            let texts = batch.batch.column(1).as_any();
            let texts = texts.downcast_ref::<StringViewArray>().unwrap();
            let keys = keys.unwrap();
            [
                keys.values().inner().data_ptr(),
                keys.nulls().unwrap().buffer().data_ptr(),
                texts.views().inner().data_ptr(),
                texts.data_buffers()[0].data_ptr(),
                batch.weights.as_ref().unwrap().values().inner().data_ptr(),
            ]
        };
        assert_eq!(buffers(&decoded.clone()), buffers(&decoded));
        assert_eq!(buffers(&decoded.slice(8, 20)), buffers(&decoded));
    }

    #[test]
    fn sliced_boolean_and_null_bitmaps_roundtrip_cleanly() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("b", arrow_schema::DataType::Boolean, true),
            Field::new("n", arrow_schema::DataType::Int64, false),
        ]));
        let rows: Vec<Vec<Value>> = (0..25)
            .map(|i| {
                let b = if i % 3 == 0 {
                    Value::Null
                } else {
                    Value::Bool(i % 2 == 1)
                };
                vec![b, Value::Int64(i)]
            })
            .collect();
        let rb = rows_to_record_batch(&schema, &rows).unwrap();
        let full = ExecBatch::with_weights(rb, Int64Array::from(vec![1i64; 25])).unwrap();
        // Slice at non-byte-aligned offset 3!
        let sliced = full.slice(3, 13);
        let mut buf = Vec::new();
        encode_exec_batch(&sliced, &mut buf).unwrap();
        let mut cur = buf.as_slice();
        let decoded = decode_exec_batch(&mut cur, Some(&schema)).unwrap();
        assert_eq!(decoded.num_rows(), 13);
        let orig_b = sliced
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        let dec_b = decoded
            .batch
            .column(0)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        for i in 0..13 {
            assert_eq!(orig_b.is_null(i), dec_b.is_null(i));
            if !orig_b.is_null(i) {
                assert_eq!(orig_b.value(i), dec_b.value(i));
            }
        }
    }

    /// A minimal single-column `ExecBatch` with the given weights.
    fn weighted_batch(ids: &[i64], weights: Vec<i64>) -> ExecBatch {
        let schema = TableSchema {
            table_id: TableId(1),
            name: "t".into(),
            version: 1,
            columns: vec![ColumnDef::new("id", DataType::Int64, false)],
        };
        let rows: Vec<Vec<Value>> = ids.iter().map(|&i| vec![Value::Int64(i)]).collect();
        let rb = rows_to_record_batch(&schema.to_arrow_schema(None, false), &rows).unwrap();
        ExecBatch::with_weights(rb, Int64Array::from(weights)).unwrap()
    }

    /// Regression for F-010: the header layout is a published wire format shared with the Phase
    /// 4B/5 `.run`/`.spine` files, so pin every field's byte range. A drift here silently
    /// misparses every block written by a reader built to the old offsets.
    #[test]
    fn columnar_block_header_field_offsets_are_pinned() {
        let mut out = Vec::new();
        encode_exec_batch(&weighted_batch(&[7, 8], vec![1, -1]), &mut out).unwrap();
        assert!(out.len() > BLOCK_HEADER_LEN);

        assert_eq!(&out[0..4], &BLOCK_MAGIC, "magic at [0..4]");
        assert_eq!(
            u32::from_le_bytes(out[4..8].try_into().unwrap()),
            2,
            "row_count at [4..8]"
        );
        assert_eq!(
            u32::from_le_bytes(out[8..12].try_into().unwrap()),
            1,
            "col_count at [8..12]"
        );
        assert_eq!(
            u32::from_le_bytes(out[12..16].try_into().unwrap()),
            FLAG_HAS_WEIGHTS,
            "flags at [12..16]"
        );
        assert_eq!(
            u32::from_le_bytes(out[16..20].try_into().unwrap()) as usize,
            out.len() - BLOCK_HEADER_LEN,
            "payload_len at [16..20]"
        );
        // The checksum at [20..24] covers [4..20] || payload -- not the payload alone. Computed
        // here from `crc32c` directly rather than through `block_crc`: routing the expectation
        // through the same helper the encoder uses makes the assertion self-consistent, so it
        // would hold just as well for a payload-only CRC and assert nothing about coverage.
        let mut covered = Vec::new();
        covered.extend_from_slice(&out[4..20]);
        covered.extend_from_slice(&out[BLOCK_HEADER_LEN..]);
        assert_eq!(
            u32::from_le_bytes(out[20..24].try_into().unwrap()),
            crc32c(&covered),
            "crc32c at [20..24] over the covered header || payload"
        );
        assert_ne!(
            u32::from_le_bytes(out[20..24].try_into().unwrap()),
            crc32c(&out[BLOCK_HEADER_LEN..]),
            "the checksum must not be over the payload alone"
        );
        assert_eq!(BLOCK_CRC_HEADER_LEN, 20 - 4);
        assert_eq!(BLOCK_HEADER_LEN, 24);
    }

    /// Defence-in-depth guard for F-010, deliberately **not** a red-pre-fix regression test.
    ///
    /// The audit states that with a payload-only CRC a flipped bit in `row_count`, `col_count`,
    /// `flags` or `payload_len` "passes validation undetected". That premise does not actually
    /// hold in this codec: every such flip is caught downstream anyway -- a changed
    /// `row_count`/`col_count`/`payload_len` contradicts the payload geometry, and every `flags`
    /// bit is rejected as either unknown or (post-F-039) reserved. So widening the CRC closes a
    /// latent gap rather than an exploitable one; its value is for the `.run`/`.spine` files this
    /// codec also serves, which have no outer frame CRC and whose future readers may not repeat
    /// those downstream checks.
    ///
    /// This sweep therefore passes both before and after the fix. It is kept because it fails if
    /// a future refactor removes any one of those overlapping checks. The assertion that actually
    /// pins CRC *coverage* is in `columnar_block_header_field_offsets_are_pinned`.
    #[test]
    fn every_single_bit_flip_in_a_columnar_block_header_is_detected() {
        let mut good = Vec::new();
        encode_exec_batch(&weighted_batch(&[7, 8], vec![1, -1]), &mut good).unwrap();
        decode_exec_batch(&mut good.as_slice(), None).expect("the unmodified block must decode");

        // Bytes [4..24]: every flip must be rejected -- by the CRC, or by a field check that
        // runs only because the CRC vouched for the bytes first.
        for byte in 4..BLOCK_HEADER_LEN {
            for bit in 0..8u32 {
                let mut corrupt = good.clone();
                corrupt[byte] ^= 1u8 << bit;
                assert!(
                    decode_exec_batch(&mut corrupt.as_slice(), None).is_err(),
                    "flipping bit {bit} of header byte {byte} must not decode"
                );
            }
        }
        // Bytes [0..4] are excluded from CRC coverage on purpose; the magic comparison rejects
        // them instead, so they must still never decode.
        for byte in 0..4 {
            for bit in 0..8u32 {
                let mut corrupt = good.clone();
                corrupt[byte] ^= 1u8 << bit;
                assert!(
                    decode_exec_batch(&mut corrupt.as_slice(), None).is_err(),
                    "flipping bit {bit} of magic byte {byte} must not decode"
                );
            }
        }
    }

    /// Regression for F-039: `FLAG_HAS_KEYS` is a known bit with no key-section decoder, so a
    /// future `.run` block setting it used to decode as *keyless* -- silently dropping its keys.
    #[test]
    fn the_reserved_has_keys_flag_is_refused_rather_than_decoded_as_keyless() {
        // A correct CRC, so this reaches the flag check rather than stopping at the checksum.
        let block = crafted_block(0, 0, FLAG_HAS_KEYS, &[0u8; 0]);
        match decode_exec_batch(&mut block.as_slice(), None) {
            Err(Error::InvalidSchema(msg)) => {
                assert!(msg.contains("FLAG_HAS_KEYS"), "{msg}");
                assert!(msg.contains("keyless"), "{msg}");
            }
            other => panic!("expected the reserved flag to be refused, got {other:?}"),
        }
        // A genuinely unknown bit still reports differently, so the two cases stay separable.
        let block = crafted_block(0, 0, 1 << 7, &[0u8; 0]);
        match decode_exec_batch(&mut block.as_slice(), None) {
            Err(Error::InvalidSchema(msg)) => assert!(msg.contains("unknown"), "{msg}"),
            other => panic!("expected an unknown-flag error, got {other:?}"),
        }
    }

    /// Regression for F-028: the no-zero-weight Z-set invariant was enforced only at decode, so
    /// a producer bug wrote a durable frame that every reader rejected forever -- poisoning the
    /// stream from that point instead of failing the offending commit.
    #[test]
    fn a_zero_weight_row_is_refused_at_encode_time_not_only_at_decode() {
        let entry = CdcEntry::ZSetDelta {
            table_id: TableId(1),
            schema_version: 1,
            delta: weighted_batch(&[1, 2, 3], vec![1, 0, -1]),
        };
        let mut out = Vec::new();
        match encode_cdc_entry(&entry, &mut out) {
            Err(Error::InvalidSchema(msg)) => {
                assert!(msg.contains("row 1"), "the offending row is named: {msg}");
                assert!(msg.contains("weight 0"), "{msg}");
            }
            other => panic!("expected encode to refuse a zero weight, got {other:?}"),
        }

        // Paired decode-side rejection: still enforced, as defence in depth against a foreign
        // or corrupted producer that bypassed the encoder entirely.
        let mut hand_rolled = Vec::new();
        hand_rolled.push(ENTRY_TAG_ZSET_DELTA);
        hand_rolled.extend_from_slice(&1u32.to_le_bytes());
        hand_rolled.extend_from_slice(&1u32.to_le_bytes());
        encode_exec_batch(&weighted_batch(&[1, 2], vec![1, 0]), &mut hand_rolled).unwrap();
        match decode_cdc_entry(&mut hand_rolled.as_slice(), |_, _| None) {
            Err(Error::InvalidSchema(msg)) => assert!(msg.contains("zero-weight"), "{msg}"),
            other => panic!("expected decode to refuse a zero weight, got {other:?}"),
        }

        // A delta with no zero weights still encodes and round-trips.
        let ok = CdcEntry::ZSetDelta {
            table_id: TableId(1),
            schema_version: 1,
            delta: weighted_batch(&[1, 2], vec![2, -3]),
        };
        let mut out = Vec::new();
        encode_cdc_entry(&ok, &mut out).unwrap();
        assert!(decode_cdc_entry(&mut out.as_slice(), |_, _| None).is_ok());
    }

    /// Regression for F-027: without `recorded_schema` the helper normalized purely
    /// positionally, validating the shared prefix by Arrow data type only and then adopting the
    /// target's field names wholesale -- silently relabelling columns if the orders diverged.
    #[test]
    fn normalize_rejects_a_shared_prefix_that_is_not_the_same_columns() {
        let recorded = TableSchema {
            table_id: TableId(1),
            name: "t".into(),
            version: 1,
            columns: vec![ColumnDef::new("id", DataType::Int64, false)],
        };
        let delta = weighted_batch(&[10, 20], vec![1, -1]);

        let renamed = TableSchema {
            version: 2,
            columns: vec![
                // Same Arrow type, different name: positional normalization accepted this and
                // handed the consumer `id` data labelled `account`.
                ColumnDef::new("account", DataType::Int64, false),
                ColumnDef::new("tag", DataType::VarChar, true),
            ],
            ..recorded.clone()
        };
        match normalize_delta_to_schema(delta.clone(), &recorded, &renamed) {
            Err(Error::InvalidSchema(msg)) => {
                assert!(msg.contains("'id'") && msg.contains("'account'"), "{msg}");
            }
            other => panic!("expected a renamed-prefix error, got {other:?}"),
        }

        let retyped = TableSchema {
            version: 2,
            columns: vec![
                ColumnDef::new("id", DataType::Int32, false),
                ColumnDef::new("tag", DataType::VarChar, true),
            ],
            ..recorded.clone()
        };
        assert!(matches!(
            normalize_delta_to_schema(delta.clone(), &recorded, &retyped),
            Err(Error::InvalidSchema(_))
        ));

        let narrower = TableSchema {
            version: 2,
            columns: Vec::new(),
            ..recorded.clone()
        };
        match normalize_delta_to_schema(delta.clone(), &recorded, &narrower) {
            Err(Error::InvalidSchema(msg)) => assert!(msg.contains("narrower"), "{msg}"),
            other => panic!("expected a narrower-schema error, got {other:?}"),
        }

        // A NOT NULL column added with no default cannot be materialized for historical rows.
        let not_null_added = TableSchema {
            version: 2,
            columns: vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("required", DataType::Int64, false),
            ],
            ..recorded.clone()
        };
        match normalize_delta_to_schema(delta.clone(), &recorded, &not_null_added) {
            Err(Error::InvalidSchema(msg)) => {
                assert!(msg.contains("'required'") && msg.contains("NOT"), "{msg}");
            }
            other => panic!("expected a NOT NULL-without-default error, got {other:?}"),
        }

        // A delta whose column count disagrees with the schema it claims to be recorded under.
        let wrong_recorded = TableSchema {
            columns: vec![
                ColumnDef::new("id", DataType::Int64, false),
                ColumnDef::new("extra", DataType::Int64, true),
            ],
            ..recorded.clone()
        };
        match normalize_delta_to_schema(delta, &wrong_recorded, &not_null_added) {
            Err(Error::InvalidSchema(msg)) => assert!(msg.contains("recorded schema"), "{msg}"),
            other => panic!("expected a recorded-schema arity error, got {other:?}"),
        }
    }

    #[test]
    fn normalize_delta_pads_added_columns_with_defaults() {
        let mut schema = TableSchema {
            table_id: TableId(1),
            name: "t".into(),
            version: 1,
            columns: vec![ColumnDef::new("id", DataType::Int64, false)],
        };
        let rb = rows_to_record_batch(
            &schema.to_arrow_schema(None, false),
            &[vec![Value::Int64(10)], vec![Value::Int64(20)]],
        )
        .unwrap();
        let delta = ExecBatch::with_weights(rb, Int64Array::from(vec![1, -1])).unwrap();
        // The delta was recorded under v1; keep it to pass as `recorded_schema`.
        let recorded = schema.clone();

        schema.version = 2;
        schema.columns.push(
            ColumnDef::new("tag", DataType::VarChar, false)
                .with_default(Value::VarChar("v2".into())),
        );
        schema
            .columns
            .push(ColumnDef::new("note", DataType::Int32, true));

        let normalized = normalize_delta_to_schema(delta, &recorded, &schema).unwrap();
        assert_eq!(normalized.num_columns(), 3);
        assert_eq!(normalized.weights_slice(), Some(&[1i64, -1][..]));
        let tags = normalized
            .batch
            .column(1)
            .as_any()
            .downcast_ref::<StringViewArray>()
            .unwrap();
        assert_eq!(tags.value(0), "v2");
        assert_eq!(tags.value(1), "v2");
        assert_eq!(normalized.batch.column(2).null_count(), 2);
    }
}
