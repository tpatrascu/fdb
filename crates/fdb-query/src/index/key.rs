//! Order-preserving binary key encoding for secondary B+ tree indexes.
//!
//! Every physical index entry encodes `(col_0, col_1, ..., col_{k-1}, RowId)` into a
//! self-delimiting byte string whose lexicographic byte order (`&[u8]::cmp`) matches exact
//! SQL ascending order with `NULLS LAST`:
//! - Non-null values begin with tag `0x01`.
//! - `NULL` is encoded as a single byte `0x02` (sorting strictly after all non-null values).
//! - Fixed-width integers/timestamps use big-endian with sign-bit flipping for signed types.
//! - Floats use IEEE-754 **total-order** bits with no canonicalization, so key order and key
//!   equality are byte-for-byte the engine's one float contract: `f32::total_cmp` /
//!   `f64::total_cmp`, as used by `sql::expr::sql_compare`, `types::OrdValue` (DBSP keys and
//!   sort order) and the arrow-rs comparison kernels behind scan pushdown. In particular
//!   `-0.0 < +0.0` and NaN sorts by its bit pattern, in both the index and every other
//!   comparison. Canonicalizing `-0.0` to `+0.0` here would make an exclusive index bound
//!   exclude *both* representations and make `UNIQUE` reject values the engine's own `=`
//!   operator reports as different.
//! - `VarChar` / `VarBytes` use prefix-free escaped bytes (`0x00 -> 0x00 0xFF`, terminated by `0x00 0x00`).
//! - The 8-byte big-endian `RowId` suffix makes every physical leaf entry globally unique.

use arrow_array::{
    Array, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array,
    ListArray, RecordBatch, StringViewArray, TimestampMicrosecondArray, UInt64Array,
};
use arrow_schema::{DataType as ArrowDataType, TimeUnit};

use crate::error::{Error, Result};
use crate::exec::stop;
use crate::types::{DataType, RowId, Value};

pub const TAG_NULL_FIRST: u8 = 0x00;
pub const TAG_NON_NULL: u8 = 0x01;
pub const TAG_NULL: u8 = 0x02;
pub const ROW_ID_SUFFIX_LEN: usize = 8;

/// Reserved per-page headroom for index header + minimum slot directory.
pub const INDEX_KEY_HEADROOM: usize = 128;

/// Maximum encoded index entry byte length (including the 8-byte `RowId` suffix):
/// `(page_size - 128) / 4` (~`page_size / 4`).
///
/// With a single on-page `high_key`, this mathematically guarantees every leaf and internal
/// page fits at least 3 max-sized entries + `high_key`, ensuring non-degenerate splits.
#[inline]
pub const fn max_index_key_len(page_size: usize) -> usize {
    (page_size - INDEX_KEY_HEADROOM) / 4
}

/// Append the order-preserving encoding of a single `Value` to `out`.
pub fn encode_value(value: &Value, out: &mut Vec<u8>) {
    match value {
        Value::Null => out.push(TAG_NULL),
        Value::Bool(v) => {
            out.push(TAG_NON_NULL);
            out.push(u8::from(*v));
        }
        Value::Int32(v) => {
            out.push(TAG_NON_NULL);
            let ordered = (*v as u32) ^ 0x8000_0000;
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        Value::Int64(v) | Value::Timestamp(v) => {
            out.push(TAG_NON_NULL);
            let ordered = (*v as u64) ^ 0x8000_0000_0000_0000;
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        Value::UInt64(v) => {
            out.push(TAG_NON_NULL);
            out.extend_from_slice(&v.to_be_bytes());
        }
        Value::Float32(v) => {
            out.push(TAG_NON_NULL);
            let bits = v.to_bits();
            let ordered = if bits & 0x8000_0000 != 0 {
                !bits
            } else {
                bits ^ 0x8000_0000
            };
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        Value::Float64(v) => {
            out.push(TAG_NON_NULL);
            let bits = v.to_bits();
            let ordered = if bits & 0x8000_0000_0000_0000 != 0 {
                !bits
            } else {
                bits ^ 0x8000_0000_0000_0000
            };
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        Value::VarChar(s) => {
            out.push(TAG_NON_NULL);
            encode_ordered_bytes(s.as_bytes(), out);
        }
        Value::VarBytes(b) => {
            out.push(TAG_NON_NULL);
            encode_ordered_bytes(b, out);
        }
        Value::List { values, .. } => {
            out.push(TAG_NON_NULL);
            for item in values {
                out.push(0x01);
                encode_value(item, out);
            }
            out.push(0x00);
        }
    }
}

/// Append the order-preserving encoding of a single `Value` with configurable `asc` and `nulls_first`.
///
/// - `nulls_first = true` encodes `NULL` as `0x00` (before `TAG_NON_NULL = 0x01`).
/// - `nulls_first = false` encodes `NULL` as `0x02` (after `TAG_NON_NULL = 0x01`).
/// - `asc = false` bitwise-inverts every non-null payload byte (including varlen terminators) so
///   lexicographic byte order is exact reverse `total_cmp` order.
pub fn encode_value_ordered(value: &Value, asc: bool, nulls_first: bool, out: &mut Vec<u8>) {
    if matches!(value, Value::Null) {
        out.push(if nulls_first {
            TAG_NULL_FIRST
        } else {
            TAG_NULL
        });
        return;
    }
    let start = out.len();
    encode_value(value, out);
    if !asc {
        for b in &mut out[start + 1..] {
            *b = !*b;
        }
    }
}

/// Append order-preserving encoded sort-key bytes for every row of an Arrow column into `row_keys`.
///
/// Operates directly on typed Arrow slices with zero `Value` allocation.
pub fn encode_sort_key_column(
    array: &dyn Array,
    asc: bool,
    nulls_first: bool,
    row_keys: &mut [Vec<u8>],
) -> Result<()> {
    if array.len() != row_keys.len() {
        return Err(Error::InvalidSchema(format!(
            "encode_sort_key_column length mismatch: array has {} rows, row_keys has {}",
            array.len(),
            row_keys.len()
        )));
    }
    /// Rows between two looks at whether to stop.
    const CHUNK: usize = 4096;
    if array.len() <= CHUNK {
        return encode_sort_key_rows(array, asc, nulls_first, row_keys);
    }
    for (i, row_keys) in row_keys.chunks_mut(CHUNK).enumerate() {
        stop::check()?;
        let rows = array.slice(i * CHUNK, row_keys.len());
        encode_sort_key_rows(rows.as_ref(), asc, nulls_first, row_keys)?;
    }
    Ok(())
}

fn encode_sort_key_rows(
    array: &dyn Array,
    asc: bool,
    nulls_first: bool,
    row_keys: &mut [Vec<u8>],
) -> Result<()> {
    let null_tag = if nulls_first {
        TAG_NULL_FIRST
    } else {
        TAG_NULL
    };

    #[inline]
    fn maybe_invert(bytes: &mut [u8], asc: bool) {
        if !asc {
            for b in bytes {
                *b = !*b;
            }
        }
    }

    let mut poller = stop::Poller::default();
    match array.data_type() {
        ArrowDataType::Null => {
            for k in row_keys.iter_mut() {
                k.push(null_tag);
            }
        }
        ArrowDataType::Boolean => {
            let a = array.as_any().downcast_ref::<BooleanArray>().unwrap();
            for (i, k) in row_keys.iter_mut().enumerate() {
                if a.is_null(i) {
                    k.push(null_tag);
                } else {
                    k.push(TAG_NON_NULL);
                    let mut b = u8::from(a.value(i));
                    if !asc {
                        b = !b;
                    }
                    k.push(b);
                }
            }
        }
        ArrowDataType::Int32 => {
            let a = array.as_any().downcast_ref::<Int32Array>().unwrap();
            let vals = a.values();
            for (i, k) in row_keys.iter_mut().enumerate() {
                if a.is_null(i) {
                    k.push(null_tag);
                } else {
                    k.push(TAG_NON_NULL);
                    let mut ordered = (vals[i] as u32) ^ 0x8000_0000;
                    if !asc {
                        ordered = !ordered;
                    }
                    k.extend_from_slice(&ordered.to_be_bytes());
                }
            }
        }
        ArrowDataType::Int64 => {
            let a = array.as_any().downcast_ref::<Int64Array>().unwrap();
            let vals = a.values();
            for (i, k) in row_keys.iter_mut().enumerate() {
                if a.is_null(i) {
                    k.push(null_tag);
                } else {
                    k.push(TAG_NON_NULL);
                    let mut ordered = (vals[i] as u64) ^ 0x8000_0000_0000_0000;
                    if !asc {
                        ordered = !ordered;
                    }
                    k.extend_from_slice(&ordered.to_be_bytes());
                }
            }
        }
        ArrowDataType::Timestamp(TimeUnit::Microsecond, None) => {
            let a = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            let vals = a.values();
            for (i, k) in row_keys.iter_mut().enumerate() {
                if a.is_null(i) {
                    k.push(null_tag);
                } else {
                    k.push(TAG_NON_NULL);
                    let mut ordered = (vals[i] as u64) ^ 0x8000_0000_0000_0000;
                    if !asc {
                        ordered = !ordered;
                    }
                    k.extend_from_slice(&ordered.to_be_bytes());
                }
            }
        }
        ArrowDataType::UInt64 => {
            let a = array.as_any().downcast_ref::<UInt64Array>().unwrap();
            let vals = a.values();
            for (i, k) in row_keys.iter_mut().enumerate() {
                if a.is_null(i) {
                    k.push(null_tag);
                } else {
                    k.push(TAG_NON_NULL);
                    let mut ordered = vals[i];
                    if !asc {
                        ordered = !ordered;
                    }
                    k.extend_from_slice(&ordered.to_be_bytes());
                }
            }
        }
        ArrowDataType::Float32 => {
            let a = array.as_any().downcast_ref::<Float32Array>().unwrap();
            let vals = a.values();
            for (i, k) in row_keys.iter_mut().enumerate() {
                if a.is_null(i) {
                    k.push(null_tag);
                } else {
                    k.push(TAG_NON_NULL);
                    let bits = vals[i].to_bits();
                    let mut ordered = if bits & 0x8000_0000 != 0 {
                        !bits
                    } else {
                        bits ^ 0x8000_0000
                    };
                    if !asc {
                        ordered = !ordered;
                    }
                    k.extend_from_slice(&ordered.to_be_bytes());
                }
            }
        }
        ArrowDataType::Float64 => {
            let a = array.as_any().downcast_ref::<Float64Array>().unwrap();
            let vals = a.values();
            for (i, k) in row_keys.iter_mut().enumerate() {
                if a.is_null(i) {
                    k.push(null_tag);
                } else {
                    k.push(TAG_NON_NULL);
                    let bits = vals[i].to_bits();
                    let mut ordered = if bits & 0x8000_0000_0000_0000 != 0 {
                        !bits
                    } else {
                        bits ^ 0x8000_0000_0000_0000
                    };
                    if !asc {
                        ordered = !ordered;
                    }
                    k.extend_from_slice(&ordered.to_be_bytes());
                }
            }
        }
        ArrowDataType::Utf8View => {
            let a = array.as_any().downcast_ref::<StringViewArray>().unwrap();
            for (i, k) in row_keys.iter_mut().enumerate() {
                if a.is_null(i) {
                    k.push(null_tag);
                } else {
                    k.push(TAG_NON_NULL);
                    let start = k.len();
                    poller.spend(a.value(i).len())?;
                    encode_ordered_bytes(a.value(i).as_bytes(), k);
                    maybe_invert(&mut k[start..], asc);
                }
            }
        }
        ArrowDataType::BinaryView => {
            let a = array.as_any().downcast_ref::<BinaryViewArray>().unwrap();
            for (i, k) in row_keys.iter_mut().enumerate() {
                if a.is_null(i) {
                    k.push(null_tag);
                } else {
                    k.push(TAG_NON_NULL);
                    let start = k.len();
                    poller.spend(a.value(i).len())?;
                    encode_ordered_bytes(a.value(i), k);
                    maybe_invert(&mut k[start..], asc);
                }
            }
        }
        ArrowDataType::List(_) => {
            let a = array.as_any().downcast_ref::<ListArray>().unwrap();
            for (i, k) in row_keys.iter_mut().enumerate() {
                if a.is_null(i) {
                    k.push(null_tag);
                } else {
                    k.push(TAG_NON_NULL);
                    let start = k.len();
                    poller.spend(a.value_length(i) as usize * 8)?;
                    encode_arrow_list_payload_asc(a, i, k)?;
                    maybe_invert(&mut k[start..], asc);
                }
            }
        }
        other => {
            return Err(Error::Unsupported(format!(
                "unsupported Arrow sort key type: {other}"
            )));
        }
    }
    Ok(())
}

/// Encode all columns of `batch` into canonical ascending `NULLS LAST` key bytes per row
/// (exact `OrdValue` / `total_cmp` bit-identity for `Distinct` and `GROUP BY`).
pub fn encode_row_key_columns(batch: &RecordBatch) -> Result<Vec<Vec<u8>>> {
    let n = batch.num_rows();
    let mut keys = vec![Vec::with_capacity(batch.num_columns() * 10); n];
    for col in batch.columns() {
        encode_sort_key_column(col.as_ref(), true, false, &mut keys)?;
    }
    Ok(keys)
}

/// Exact total encoded sort-key bytes for `array[offset..offset + len]`, allocating zero heap
/// memory. Accounts for `0x00 -> 0x00 0xFF` escaping and `0x00 0x00` terminators on varlen
/// columns.
pub(crate) fn encoded_sort_key_column_total_bytes(
    array: &dyn Array,
    offset: usize,
    len: usize,
) -> Result<usize> {
    let end = offset.checked_add(len).ok_or_else(|| {
        Error::InvalidSchema("encoded_sort_key_column_total_bytes range overflow".into())
    })?;
    if end > array.len() {
        return Err(Error::InvalidSchema(format!(
            "encoded_sort_key_column_total_bytes range {offset}..{end} out of bounds ({})",
            array.len()
        )));
    }
    let mut total = 0usize;
    let mut poller = stop::Poller::default();
    // A NULL needs one byte.
    let fixed = |width: usize| {
        let nulls = array.slice(offset, len).null_count();
        len.saturating_mul(width) - nulls * (width - 1)
    };
    match array.data_type() {
        ArrowDataType::Null => total = len,
        ArrowDataType::Boolean => total = fixed(2),
        ArrowDataType::Int32 | ArrowDataType::Float32 => total = fixed(5),
        ArrowDataType::Int64
        | ArrowDataType::Float64
        | ArrowDataType::UInt64
        | ArrowDataType::Timestamp(TimeUnit::Microsecond, None) => total = fixed(9),
        ArrowDataType::Utf8View => {
            let a = array.as_any().downcast_ref::<StringViewArray>().unwrap();
            for r in offset..end {
                if a.is_null(r) {
                    total = total.saturating_add(1);
                } else {
                    let b = a.value(r).as_bytes();
                    poller.spend(b.len())?;
                    let zeros = b.iter().filter(|&&x| x == 0).count();
                    total = total.saturating_add(3 + b.len() + zeros);
                }
            }
        }
        ArrowDataType::BinaryView => {
            let a = array.as_any().downcast_ref::<BinaryViewArray>().unwrap();
            for r in offset..end {
                if a.is_null(r) {
                    total = total.saturating_add(1);
                } else {
                    let b = a.value(r);
                    poller.spend(b.len())?;
                    let zeros = b.iter().filter(|&&x| x == 0).count();
                    total = total.saturating_add(3 + b.len() + zeros);
                }
            }
        }
        ArrowDataType::List(_) => {
            let a = array.as_any().downcast_ref::<ListArray>().unwrap();
            for r in offset..end {
                poller.spend(a.value_length(r) as usize * 8)?;
                total = total.saturating_add(encoded_arrow_value_len(a, r)?);
            }
        }
        other => {
            return Err(Error::Unsupported(format!(
                "unsupported Arrow sort key type: {other}"
            )));
        }
    }
    Ok(total)
}

fn add_encoded_sort_key_column_lengths(
    array: &dyn Array,
    offset: usize,
    len: usize,
    row_lens: &mut [usize],
) -> Result<()> {
    let end = offset.checked_add(len).ok_or_else(|| {
        Error::InvalidSchema("add_encoded_sort_key_column_lengths range overflow".into())
    })?;
    if end > array.len() || row_lens.len() != len {
        return Err(Error::InvalidSchema(format!(
            "add_encoded_sort_key_column_lengths range {offset}..{end} invalid for array len {} / row_lens {}",
            array.len(),
            row_lens.len()
        )));
    }
    match array.data_type() {
        ArrowDataType::Null => {
            for l in row_lens.iter_mut() {
                *l += 1;
            }
        }
        ArrowDataType::Boolean => {
            for (i, l) in row_lens.iter_mut().enumerate() {
                *l += if array.is_null(offset + i) { 1 } else { 2 };
            }
        }
        ArrowDataType::Int32 | ArrowDataType::Float32 => {
            for (i, l) in row_lens.iter_mut().enumerate() {
                *l += if array.is_null(offset + i) { 1 } else { 5 };
            }
        }
        ArrowDataType::Int64
        | ArrowDataType::Float64
        | ArrowDataType::UInt64
        | ArrowDataType::Timestamp(TimeUnit::Microsecond, None) => {
            for (i, l) in row_lens.iter_mut().enumerate() {
                *l += if array.is_null(offset + i) { 1 } else { 9 };
            }
        }
        ArrowDataType::Utf8View => {
            let a = array.as_any().downcast_ref::<StringViewArray>().unwrap();
            let mut poller = stop::Poller::default();
            for (i, l) in row_lens.iter_mut().enumerate() {
                let r = offset + i;
                if a.is_null(r) {
                    *l += 1;
                } else {
                    let b = a.value(r).as_bytes();
                    poller.spend(b.len())?;
                    let zeros = b.iter().filter(|&&x| x == 0).count();
                    *l += 3 + b.len() + zeros;
                }
            }
        }
        ArrowDataType::BinaryView => {
            let a = array.as_any().downcast_ref::<BinaryViewArray>().unwrap();
            let mut poller = stop::Poller::default();
            for (i, l) in row_lens.iter_mut().enumerate() {
                let r = offset + i;
                if a.is_null(r) {
                    *l += 1;
                } else {
                    let b = a.value(r);
                    poller.spend(b.len())?;
                    let zeros = b.iter().filter(|&&x| x == 0).count();
                    *l += 3 + b.len() + zeros;
                }
            }
        }
        ArrowDataType::List(_) => {
            let a = array.as_any().downcast_ref::<ListArray>().unwrap();
            let mut poller = stop::Poller::default();
            for (i, l) in row_lens.iter_mut().enumerate() {
                poller.spend(a.value_length(offset + i) as usize * 8)?;
                *l += encoded_arrow_value_len(a, offset + i)?;
            }
        }
        other => {
            return Err(Error::Unsupported(format!(
                "unsupported Arrow sort key type: {other}"
            )));
        }
    }
    Ok(())
}

fn encode_sort_key_column_into_flat(
    array: &dyn Array,
    offset: usize,
    len: usize,
    asc: bool,
    nulls_first: bool,
    buf: &mut [u8],
    cursors: &mut [usize],
) -> Result<()> {
    let null_tag = if nulls_first {
        TAG_NULL_FIRST
    } else {
        TAG_NULL
    };
    let mut poller = stop::Poller::default();
    #[inline]
    fn write_ordered_bytes_flat(
        bytes: &[u8],
        asc: bool,
        dst: &mut [u8],
        pos: &mut usize,
        poller: &mut stop::Poller,
    ) -> Result<()> {
        let start = *pos;
        for piece in bytes.chunks(64 * 1024) {
            poller.spend(piece.len())?;
            for &b in piece {
                if b == 0x00 {
                    dst[*pos] = 0x00;
                    dst[*pos + 1] = 0xFF;
                    *pos += 2;
                } else {
                    dst[*pos] = b;
                    *pos += 1;
                }
            }
        }
        dst[*pos] = 0x00;
        dst[*pos + 1] = 0x00;
        *pos += 2;
        if !asc {
            for b in &mut dst[start..*pos] {
                *b = !*b;
            }
        }
        Ok(())
    }

    match array.data_type() {
        ArrowDataType::Null => {
            for p in cursors.iter_mut().take(len) {
                buf[*p] = null_tag;
                *p += 1;
            }
        }
        ArrowDataType::Boolean => {
            let a = array.as_any().downcast_ref::<BooleanArray>().unwrap();
            for (i, p) in cursors.iter_mut().enumerate().take(len) {
                let r = offset + i;
                if a.is_null(r) {
                    buf[*p] = null_tag;
                    *p += 1;
                } else {
                    buf[*p] = TAG_NON_NULL;
                    let b = u8::from(a.value(r));
                    buf[*p + 1] = if asc { b } else { !b };
                    *p += 2;
                }
            }
        }
        ArrowDataType::Int32 => {
            let a = array.as_any().downcast_ref::<Int32Array>().unwrap();
            let vals = a.values();
            for (i, p) in cursors.iter_mut().enumerate().take(len) {
                let r = offset + i;
                if a.is_null(r) {
                    buf[*p] = null_tag;
                    *p += 1;
                } else {
                    buf[*p] = TAG_NON_NULL;
                    let mut ordered = (vals[r] as u32) ^ 0x8000_0000;
                    if !asc {
                        ordered = !ordered;
                    }
                    buf[*p + 1..*p + 5].copy_from_slice(&ordered.to_be_bytes());
                    *p += 5;
                }
            }
        }
        ArrowDataType::Int64 => {
            let a = array.as_any().downcast_ref::<Int64Array>().unwrap();
            let vals = a.values();
            for (i, p) in cursors.iter_mut().enumerate().take(len) {
                let r = offset + i;
                if a.is_null(r) {
                    buf[*p] = null_tag;
                    *p += 1;
                } else {
                    buf[*p] = TAG_NON_NULL;
                    let mut ordered = (vals[r] as u64) ^ 0x8000_0000_0000_0000;
                    if !asc {
                        ordered = !ordered;
                    }
                    buf[*p + 1..*p + 9].copy_from_slice(&ordered.to_be_bytes());
                    *p += 9;
                }
            }
        }
        ArrowDataType::Timestamp(TimeUnit::Microsecond, None) => {
            let a = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            let vals = a.values();
            for (i, p) in cursors.iter_mut().enumerate().take(len) {
                let r = offset + i;
                if a.is_null(r) {
                    buf[*p] = null_tag;
                    *p += 1;
                } else {
                    buf[*p] = TAG_NON_NULL;
                    let mut ordered = (vals[r] as u64) ^ 0x8000_0000_0000_0000;
                    if !asc {
                        ordered = !ordered;
                    }
                    buf[*p + 1..*p + 9].copy_from_slice(&ordered.to_be_bytes());
                    *p += 9;
                }
            }
        }
        ArrowDataType::UInt64 => {
            let a = array.as_any().downcast_ref::<UInt64Array>().unwrap();
            let vals = a.values();
            for (i, p) in cursors.iter_mut().enumerate().take(len) {
                let r = offset + i;
                if a.is_null(r) {
                    buf[*p] = null_tag;
                    *p += 1;
                } else {
                    buf[*p] = TAG_NON_NULL;
                    let mut ordered = vals[r];
                    if !asc {
                        ordered = !ordered;
                    }
                    buf[*p + 1..*p + 9].copy_from_slice(&ordered.to_be_bytes());
                    *p += 9;
                }
            }
        }
        ArrowDataType::Float32 => {
            let a = array.as_any().downcast_ref::<Float32Array>().unwrap();
            let vals = a.values();
            for (i, p) in cursors.iter_mut().enumerate().take(len) {
                let r = offset + i;
                if a.is_null(r) {
                    buf[*p] = null_tag;
                    *p += 1;
                } else {
                    buf[*p] = TAG_NON_NULL;
                    let bits = vals[r].to_bits();
                    let mut ordered = if bits & 0x8000_0000 != 0 {
                        !bits
                    } else {
                        bits ^ 0x8000_0000
                    };
                    if !asc {
                        ordered = !ordered;
                    }
                    buf[*p + 1..*p + 5].copy_from_slice(&ordered.to_be_bytes());
                    *p += 5;
                }
            }
        }
        ArrowDataType::Float64 => {
            let a = array.as_any().downcast_ref::<Float64Array>().unwrap();
            let vals = a.values();
            for (i, p) in cursors.iter_mut().enumerate().take(len) {
                let r = offset + i;
                if a.is_null(r) {
                    buf[*p] = null_tag;
                    *p += 1;
                } else {
                    buf[*p] = TAG_NON_NULL;
                    let bits = vals[r].to_bits();
                    let mut ordered = if bits & 0x8000_0000_0000_0000 != 0 {
                        !bits
                    } else {
                        bits ^ 0x8000_0000_0000_0000
                    };
                    if !asc {
                        ordered = !ordered;
                    }
                    buf[*p + 1..*p + 9].copy_from_slice(&ordered.to_be_bytes());
                    *p += 9;
                }
            }
        }
        ArrowDataType::Utf8View => {
            let a = array.as_any().downcast_ref::<StringViewArray>().unwrap();
            for (i, p) in cursors.iter_mut().enumerate().take(len) {
                let r = offset + i;
                if a.is_null(r) {
                    buf[*p] = null_tag;
                    *p += 1;
                } else {
                    buf[*p] = TAG_NON_NULL;
                    *p += 1;
                    write_ordered_bytes_flat(a.value(r).as_bytes(), asc, buf, p, &mut poller)?;
                }
            }
        }
        ArrowDataType::BinaryView => {
            let a = array.as_any().downcast_ref::<BinaryViewArray>().unwrap();
            for (i, p) in cursors.iter_mut().enumerate().take(len) {
                let r = offset + i;
                if a.is_null(r) {
                    buf[*p] = null_tag;
                    *p += 1;
                } else {
                    buf[*p] = TAG_NON_NULL;
                    *p += 1;
                    write_ordered_bytes_flat(a.value(r), asc, buf, p, &mut poller)?;
                }
            }
        }
        ArrowDataType::List(_) => {
            let a = array.as_any().downcast_ref::<ListArray>().unwrap();
            for (i, p) in cursors.iter_mut().enumerate().take(len) {
                let r = offset + i;
                if a.is_null(r) {
                    buf[*p] = null_tag;
                    *p += 1;
                } else {
                    buf[*p] = TAG_NON_NULL;
                    *p += 1;
                    let start = *p;
                    poller.spend(a.value_length(r) as usize * 8)?;
                    write_arrow_list_payload_asc_flat(a, r, buf, p)?;
                    if !asc {
                        for b in &mut buf[start..*p] {
                            *b = !*b;
                        }
                    }
                }
            }
        }
        other => {
            return Err(Error::Unsupported(format!(
                "unsupported Arrow sort key type: {other}"
            )));
        }
    }
    Ok(())
}

/// Encode `cols` for rows `offset..offset + len` directly into a single flat [`EncodedKeys`]
/// buffer without per-row `Vec<u8>` heap allocations or doubling reallocations.
#[doc(hidden)]
pub fn encode_sort_key_columns_flat(
    cols: &[(&dyn Array, bool, bool)],
    offset: usize,
    len: usize,
) -> Result<crate::exec::block::EncodedKeys> {
    if len == 0 {
        return Ok(crate::exec::block::EncodedKeys::new());
    }
    // Rows between two looks at whether to stop.
    const CHUNK: usize = 4096;
    let mut cursors = vec![0usize; len];
    for (i, cursors) in cursors.chunks_mut(CHUNK).enumerate() {
        stop::check()?;
        for &(col, _, _) in cols {
            let offset = offset + i * CHUNK;
            add_encoded_sort_key_column_lengths(col, offset, cursors.len(), cursors)?;
        }
    }
    let mut offsets = Vec::with_capacity(len + 1);
    let mut total = 0usize;
    offsets.push(0u32);
    for slot in &mut cursors {
        let rl = *slot;
        *slot = total;
        total = total
            .checked_add(rl)
            .ok_or_else(|| Error::SqlExec("encoded key buffer overflow".into()))?;
        let off_u32 = u32::try_from(total)
            .map_err(|_| Error::SqlExec("encoded key buffer exceeds 4 GiB".into()))?;
        offsets.push(off_u32);
    }
    let mut bytes = vec![0u8; total];
    for (i, cursors) in cursors.chunks_mut(CHUNK).enumerate() {
        stop::check()?;
        for &(col, asc, nulls_first) in cols {
            encode_sort_key_column_into_flat(
                col,
                offset + i * CHUNK,
                cursors.len(),
                asc,
                nulls_first,
                &mut bytes,
                cursors,
            )?;
        }
    }
    debug_assert!(
        cursors
            .iter()
            .enumerate()
            .all(|(i, &pos)| pos == offsets[i + 1] as usize),
        "flat key encoder cursor mismatch"
    );
    Ok(crate::exec::block::EncodedKeys { bytes, offsets })
}

/// Prefix-free order-preserving byte encoding: escape `0x00 -> 0x00 0xFF`, terminate with `0x00 0x00`.
pub(crate) fn encode_ordered_bytes(bytes: &[u8], out: &mut Vec<u8>) {
    out.reserve(bytes.len() + 2);
    for &b in bytes {
        if b == 0x00 {
            out.push(0x00);
            out.push(0xFF);
        } else {
            out.push(b);
        }
    }
    out.push(0x00);
    out.push(0x00);
}

fn encode_arrow_list_payload_asc(list: &ListArray, row: usize, out: &mut Vec<u8>) -> Result<()> {
    let offsets = list.value_offsets();
    let start = offsets[row] as usize;
    let end = offsets[row + 1] as usize;
    let values = list.values().as_ref();
    for i in start..end {
        out.push(0x01);
        encode_arrow_value_asc(values, i, out)?;
    }
    out.push(0x00);
    Ok(())
}

fn encode_arrow_value_asc(array: &dyn Array, row: usize, out: &mut Vec<u8>) -> Result<()> {
    if array.is_null(row) {
        out.push(TAG_NULL);
        return Ok(());
    }
    match array.data_type() {
        ArrowDataType::Null => out.push(TAG_NULL),
        ArrowDataType::Boolean => {
            let a = array.as_any().downcast_ref::<BooleanArray>().unwrap();
            out.push(TAG_NON_NULL);
            out.push(u8::from(a.value(row)));
        }
        ArrowDataType::Int32 => {
            let a = array.as_any().downcast_ref::<Int32Array>().unwrap();
            out.push(TAG_NON_NULL);
            let ordered = (a.value(row) as u32) ^ 0x8000_0000;
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        ArrowDataType::Int64 => {
            let a = array.as_any().downcast_ref::<Int64Array>().unwrap();
            out.push(TAG_NON_NULL);
            let ordered = (a.value(row) as u64) ^ 0x8000_0000_0000_0000;
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        ArrowDataType::Timestamp(TimeUnit::Microsecond, None) => {
            let a = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            out.push(TAG_NON_NULL);
            let ordered = (a.value(row) as u64) ^ 0x8000_0000_0000_0000;
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        ArrowDataType::UInt64 => {
            let a = array.as_any().downcast_ref::<UInt64Array>().unwrap();
            out.push(TAG_NON_NULL);
            out.extend_from_slice(&a.value(row).to_be_bytes());
        }
        ArrowDataType::Float32 => {
            let a = array.as_any().downcast_ref::<Float32Array>().unwrap();
            out.push(TAG_NON_NULL);
            let bits = a.value(row).to_bits();
            let ordered = if bits & 0x8000_0000 != 0 {
                !bits
            } else {
                bits ^ 0x8000_0000
            };
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        ArrowDataType::Float64 => {
            let a = array.as_any().downcast_ref::<Float64Array>().unwrap();
            out.push(TAG_NON_NULL);
            let bits = a.value(row).to_bits();
            let ordered = if bits & 0x8000_0000_0000_0000 != 0 {
                !bits
            } else {
                bits ^ 0x8000_0000_0000_0000
            };
            out.extend_from_slice(&ordered.to_be_bytes());
        }
        ArrowDataType::Utf8View => {
            let a = array.as_any().downcast_ref::<StringViewArray>().unwrap();
            out.push(TAG_NON_NULL);
            encode_ordered_bytes(a.value(row).as_bytes(), out);
        }
        ArrowDataType::BinaryView => {
            let a = array.as_any().downcast_ref::<BinaryViewArray>().unwrap();
            out.push(TAG_NON_NULL);
            encode_ordered_bytes(a.value(row), out);
        }
        ArrowDataType::List(_) => {
            let a = array.as_any().downcast_ref::<ListArray>().unwrap();
            out.push(TAG_NON_NULL);
            encode_arrow_list_payload_asc(a, row, out)?;
        }
        other => {
            return Err(Error::Unsupported(format!(
                "unsupported Arrow sort key type: {other}"
            )));
        }
    }
    Ok(())
}

fn encoded_arrow_value_len(array: &dyn Array, row: usize) -> Result<usize> {
    if array.is_null(row) {
        return Ok(1);
    }
    Ok(match array.data_type() {
        ArrowDataType::Null => 1,
        ArrowDataType::Boolean => 2,
        ArrowDataType::Int32 | ArrowDataType::Float32 => 5,
        ArrowDataType::Int64
        | ArrowDataType::UInt64
        | ArrowDataType::Float64
        | ArrowDataType::Timestamp(TimeUnit::Microsecond, None) => 9,
        ArrowDataType::Utf8View => {
            let a = array.as_any().downcast_ref::<StringViewArray>().unwrap();
            let b = a.value(row).as_bytes();
            let zeros = b.iter().filter(|&&x| x == 0).count();
            3 + b.len() + zeros
        }
        ArrowDataType::BinaryView => {
            let a = array.as_any().downcast_ref::<BinaryViewArray>().unwrap();
            let b = a.value(row);
            let zeros = b.iter().filter(|&&x| x == 0).count();
            3 + b.len() + zeros
        }
        ArrowDataType::List(_) => {
            let a = array.as_any().downcast_ref::<ListArray>().unwrap();
            let offsets = a.value_offsets();
            let start = offsets[row] as usize;
            let end = offsets[row + 1] as usize;
            let values = a.values().as_ref();
            // 1B outer TAG_NON_NULL + 1B list terminator 0x00 + per-element (1B marker + elem len)
            let mut total = 2usize;
            for i in start..end {
                total = total
                    .saturating_add(1)
                    .saturating_add(encoded_arrow_value_len(values, i)?);
            }
            total
        }
        other => {
            return Err(Error::Unsupported(format!(
                "unsupported Arrow sort key type: {other}"
            )));
        }
    })
}

fn write_arrow_list_payload_asc_flat(
    list: &ListArray,
    row: usize,
    dst: &mut [u8],
    pos: &mut usize,
) -> Result<()> {
    let offsets = list.value_offsets();
    let start = offsets[row] as usize;
    let end = offsets[row + 1] as usize;
    let values = list.values().as_ref();
    for i in start..end {
        dst[*pos] = 0x01;
        *pos += 1;
        write_arrow_value_asc_flat(values, i, dst, pos)?;
    }
    dst[*pos] = 0x00;
    *pos += 1;
    Ok(())
}

fn write_arrow_value_asc_flat(
    array: &dyn Array,
    row: usize,
    dst: &mut [u8],
    pos: &mut usize,
) -> Result<()> {
    if array.is_null(row) {
        dst[*pos] = TAG_NULL;
        *pos += 1;
        return Ok(());
    }
    match array.data_type() {
        ArrowDataType::Null => {
            dst[*pos] = TAG_NULL;
            *pos += 1;
        }
        ArrowDataType::Boolean => {
            let a = array.as_any().downcast_ref::<BooleanArray>().unwrap();
            dst[*pos] = TAG_NON_NULL;
            dst[*pos + 1] = u8::from(a.value(row));
            *pos += 2;
        }
        ArrowDataType::Int32 => {
            let a = array.as_any().downcast_ref::<Int32Array>().unwrap();
            dst[*pos] = TAG_NON_NULL;
            let ordered = (a.value(row) as u32) ^ 0x8000_0000;
            dst[*pos + 1..*pos + 5].copy_from_slice(&ordered.to_be_bytes());
            *pos += 5;
        }
        ArrowDataType::Int64 => {
            let a = array.as_any().downcast_ref::<Int64Array>().unwrap();
            dst[*pos] = TAG_NON_NULL;
            let ordered = (a.value(row) as u64) ^ 0x8000_0000_0000_0000;
            dst[*pos + 1..*pos + 9].copy_from_slice(&ordered.to_be_bytes());
            *pos += 9;
        }
        ArrowDataType::Timestamp(TimeUnit::Microsecond, None) => {
            let a = array
                .as_any()
                .downcast_ref::<TimestampMicrosecondArray>()
                .unwrap();
            dst[*pos] = TAG_NON_NULL;
            let ordered = (a.value(row) as u64) ^ 0x8000_0000_0000_0000;
            dst[*pos + 1..*pos + 9].copy_from_slice(&ordered.to_be_bytes());
            *pos += 9;
        }
        ArrowDataType::UInt64 => {
            let a = array.as_any().downcast_ref::<UInt64Array>().unwrap();
            dst[*pos] = TAG_NON_NULL;
            dst[*pos + 1..*pos + 9].copy_from_slice(&a.value(row).to_be_bytes());
            *pos += 9;
        }
        ArrowDataType::Float32 => {
            let a = array.as_any().downcast_ref::<Float32Array>().unwrap();
            dst[*pos] = TAG_NON_NULL;
            let bits = a.value(row).to_bits();
            let ordered = if bits & 0x8000_0000 != 0 {
                !bits
            } else {
                bits ^ 0x8000_0000
            };
            dst[*pos + 1..*pos + 5].copy_from_slice(&ordered.to_be_bytes());
            *pos += 5;
        }
        ArrowDataType::Float64 => {
            let a = array.as_any().downcast_ref::<Float64Array>().unwrap();
            dst[*pos] = TAG_NON_NULL;
            let bits = a.value(row).to_bits();
            let ordered = if bits & 0x8000_0000_0000_0000 != 0 {
                !bits
            } else {
                bits ^ 0x8000_0000_0000_0000
            };
            dst[*pos + 1..*pos + 9].copy_from_slice(&ordered.to_be_bytes());
            *pos += 9;
        }
        ArrowDataType::Utf8View => {
            let a = array.as_any().downcast_ref::<StringViewArray>().unwrap();
            dst[*pos] = TAG_NON_NULL;
            *pos += 1;
            for &b in a.value(row).as_bytes() {
                if b == 0x00 {
                    dst[*pos] = 0x00;
                    dst[*pos + 1] = 0xFF;
                    *pos += 2;
                } else {
                    dst[*pos] = b;
                    *pos += 1;
                }
            }
            dst[*pos] = 0x00;
            dst[*pos + 1] = 0x00;
            *pos += 2;
        }
        ArrowDataType::BinaryView => {
            let a = array.as_any().downcast_ref::<BinaryViewArray>().unwrap();
            dst[*pos] = TAG_NON_NULL;
            *pos += 1;
            for &b in a.value(row) {
                if b == 0x00 {
                    dst[*pos] = 0x00;
                    dst[*pos + 1] = 0xFF;
                    *pos += 2;
                } else {
                    dst[*pos] = b;
                    *pos += 1;
                }
            }
            dst[*pos] = 0x00;
            dst[*pos + 1] = 0x00;
            *pos += 2;
        }
        ArrowDataType::List(_) => {
            let a = array.as_any().downcast_ref::<ListArray>().unwrap();
            dst[*pos] = TAG_NON_NULL;
            *pos += 1;
            write_arrow_list_payload_asc_flat(a, row, dst, pos)?;
        }
        other => {
            return Err(Error::Unsupported(format!(
                "unsupported Arrow sort key type: {other}"
            )));
        }
    }
    Ok(())
}

/// Encode a tuple of indexed column values (without the trailing `RowId`).
pub fn encode_key_prefix(values: &[Value]) -> Vec<u8> {
    let mut out = Vec::with_capacity(values.len() * 10);
    for v in values {
        encode_value(v, &mut out);
    }
    out
}

/// Length of the first `types.len()` encoded columns of `key`, or `None` if `key` is too short.
#[doc(hidden)]
pub fn encoded_prefix_len(key: &[u8], types: &[DataType]) -> Option<usize> {
    let mut at = 0usize;
    for ty in types {
        let tag = *key.get(at)?;
        at += 1;
        if tag == TAG_NULL {
            continue;
        }
        at = match ty {
            DataType::Bool => at + 1,
            DataType::Int32 | DataType::Float32 => at + 4,
            DataType::Int64 | DataType::UInt64 | DataType::Float64 | DataType::Timestamp => at + 8,
            // A zero byte inside the text is followed by 0xFF, so only the terminator is 00 00.
            DataType::VarChar | DataType::VarBytes => {
                at + key[at..].windows(2).position(|pair| pair == [0, 0])? + 2
            }
            DataType::List { .. } => {
                crate::exec::spill::run_file::scan_ordered_payload(key, at, *ty, true).ok()?
            }
        };
    }
    (at <= key.len()).then_some(at)
}

/// Whether one of the encoded columns of `key` is `NULL`.
#[doc(hidden)]
pub fn encoded_key_has_null(key: &[u8], types: &[DataType]) -> bool {
    let mut rest = key;
    for ty in types {
        if rest.first() == Some(&TAG_NULL) {
            return true;
        }
        match encoded_prefix_len(rest, &[*ty]) {
            Some(len) => rest = &rest[len..],
            None => return false,
        }
    }
    false
}

/// Encode a full physical secondary index leaf entry `(values..., RowId)`.
pub fn encode_index_entry(values: &[Value], row_id: RowId, page_size: usize) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(values.len() * 10 + ROW_ID_SUFFIX_LEN);
    for v in values {
        encode_value(v, &mut out);
    }
    out.extend_from_slice(&row_id.0.to_be_bytes());
    let max = max_index_key_len(page_size);
    if out.len() > max {
        return Err(Error::IndexKeyTooLarge {
            len: out.len(),
            max,
        });
    }
    Ok(out)
}

/// Encode a full physical index entry directly from a base-table row and `column_indices`.
pub fn encode_row_index_entry(
    row: &[Value],
    column_indices: &[usize],
    row_id: RowId,
    page_size: usize,
) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(column_indices.len() * 10 + ROW_ID_SUFFIX_LEN);
    for &col_idx in column_indices {
        encode_value(&row[col_idx], &mut out);
    }
    out.extend_from_slice(&row_id.0.to_be_bytes());
    let max = max_index_key_len(page_size);
    if out.len() > max {
        return Err(Error::IndexKeyTooLarge {
            len: out.len(),
            max,
        });
    }
    Ok(out)
}

/// Encode only the logical key prefix directly from a base-table row and `column_indices`.
pub fn encode_row_key_prefix(row: &[Value], column_indices: &[usize]) -> Vec<u8> {
    let mut out = Vec::with_capacity(column_indices.len() * 10);
    for &col_idx in column_indices {
        encode_value(&row[col_idx], &mut out);
    }
    out
}

/// Check if any indexed column in `row` is `Value::Null`.
#[inline]
pub fn row_key_has_null(row: &[Value], column_indices: &[usize]) -> bool {
    column_indices
        .iter()
        .any(|&idx| matches!(row[idx], Value::Null))
}

/// Extract the trailing 8-byte big-endian `RowId` from a physical index leaf entry.
#[inline]
pub fn decode_entry_row_id(entry: &[u8]) -> Result<RowId> {
    if entry.len() < ROW_ID_SUFFIX_LEN {
        return Err(Error::InvalidSchema(
            "index leaf entry shorter than 8-byte RowId suffix".into(),
        ));
    }
    let start = entry.len() - ROW_ID_SUFFIX_LEN;
    Ok(RowId(u64::from_be_bytes(
        entry[start..].try_into().unwrap(),
    )))
}

/// Return the logical key prefix (everything before the trailing 8-byte `RowId`).
#[inline]
pub fn strip_row_id(entry: &[u8]) -> &[u8] {
    &entry[..entry.len().saturating_sub(ROW_ID_SUFFIX_LEN)]
}

/// Compute the smallest byte string strictly greater than all byte strings starting with `prefix`.
/// Returns `None` if `prefix` is empty or consists solely of `0xFF` bytes (meaning `+∞`).
pub fn prefix_successor(prefix: &[u8]) -> Option<Vec<u8>> {
    let pos = prefix.iter().rposition(|&b| b < 0xFF)?;
    let mut out = prefix[..=pos].to_vec();
    out[pos] += 1;
    Some(out)
}

/// Bounds of a scan. The upper one is not part of it, and `None` is the end of the index.
type ScanBounds = (Vec<u8>, Option<Vec<u8>>);

/// Compute half-open byte scan bounds `[lower, upper)` for a secondary index query:
/// - `eq_prefix`: equality values for leading columns `0..k`.
/// - `range_lower`: optional `(val, inclusive)` bound on column `k`.
/// - `range_upper`: optional `(val, inclusive)` bound on column `k`.
///
/// Returns `None` if the predicate is statically unsatisfiable (e.g. contains `NULL` or `lower >= upper`).
/// Range bounds naturally exclude `NULL` values on column `k` because `TAG_NON_NULL (0x01) < TAG_NULL (0x02)`.
pub fn encode_scan_bounds(
    eq_prefix: &[Value],
    range_lower: Option<(&Value, bool)>,
    range_upper: Option<(&Value, bool)>,
) -> Option<ScanBounds> {
    if eq_prefix.iter().any(|v| matches!(v, Value::Null)) {
        return None;
    }
    encode_bounds_after(&encode_key_prefix(eq_prefix), range_lower, range_upper)
}

/// The bounds of all keys that begin with `base` and have text that begins with `start` after it.
#[doc(hidden)]
pub fn encode_text_start(base: &[u8], start: &str) -> ScanBounds {
    let mut lower = base.to_vec();
    encode_value(&Value::VarChar(start.into()), &mut lower);
    // Without the two bytes that end the text.
    lower.truncate(lower.len() - 2);
    let upper = prefix_successor(&lower);
    (lower, upper)
}

/// Like [`encode_scan_bounds`], for the encoded values `base` of the first columns, which can be
/// `NULL`.
#[doc(hidden)]
pub fn encode_bounds_after(
    base: &[u8],
    range_lower: Option<(&Value, bool)>,
    range_upper: Option<(&Value, bool)>,
) -> Option<ScanBounds> {
    let lower = match range_lower {
        Some((val, inclusive)) => {
            if matches!(val, Value::Null) {
                return None;
            }
            let mut p = base.to_vec();
            encode_value(val, &mut p);
            if inclusive { p } else { prefix_successor(&p)? }
        }
        None if range_upper.is_some() => {
            let mut p = base.to_vec();
            p.push(TAG_NON_NULL);
            p
        }
        None => base.to_vec(),
    };

    let upper = match range_upper {
        Some((val, inclusive)) => {
            if matches!(val, Value::Null) {
                return None;
            }
            let mut p = base.to_vec();
            encode_value(val, &mut p);
            if inclusive {
                prefix_successor(&p)
            } else {
                Some(p)
            }
        }
        None if range_lower.is_some() => {
            let mut p = base.to_vec();
            p.push(TAG_NULL);
            Some(p)
        }
        None => prefix_successor(base),
    };

    if let Some(ref hi) = upper
        && lower.as_slice() >= hi.as_slice()
    {
        return None;
    }

    Some((lower, upper))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn enc(v: Value) -> Vec<u8> {
        let mut out = Vec::new();
        encode_value(&v, &mut out);
        out
    }

    #[test]
    fn encoded_prefix_len_finds_every_column_boundary() {
        let row = [
            Value::Bool(true),
            Value::Int32(-3),
            Value::VarChar("a\0\0b".into()),
            Value::Null,
            Value::VarBytes(vec![0, 0xFF, 0]),
            Value::VarChar(String::new()),
            Value::Float64(1.5),
        ];
        let types = [
            DataType::Bool,
            DataType::Int32,
            DataType::VarChar,
            DataType::Int64,
            DataType::VarBytes,
            DataType::VarChar,
            DataType::Float64,
        ];
        let key = encode_index_entry(&row, RowId(9), 8192).unwrap();
        for n in 0..=row.len() {
            let expected = encode_key_prefix(&row[..n]).len();
            assert_eq!(encoded_prefix_len(&key, &types[..n]), Some(expected));
        }
        assert!(encoded_key_has_null(&key, &types));
        assert!(!encoded_key_has_null(&key, &types[..3]));
        assert_eq!(encoded_prefix_len(&key[..3], &types), None);
        assert_eq!(encoded_prefix_len(&[], &types), None);
    }

    /// The key codec is not allowed to have its own ordering policy: for every pair of values
    /// of the same type, byte order must agree with the comparator the rest of the engine
    /// uses (`OrdValue`, which is what `sql_compare` and the DBSP key order are built on).
    ///
    /// This is the property that the previous signed-zero canonicalization broke: the codec
    /// called `-0.0` and `+0.0` equal while every other comparison ordered `-0.0` first, so
    /// an exclusive index bound dropped both of them.
    #[test]
    fn byte_order_matches_the_engine_comparator_for_every_type() {
        use crate::types::OrdValue;
        use std::cmp::Ordering;

        let corpus: Vec<Value> = vec![
            Value::Bool(false),
            Value::Bool(true),
            Value::Int32(i32::MIN),
            Value::Int32(-1),
            Value::Int32(0),
            Value::Int32(1),
            Value::Int32(i32::MAX),
            Value::Int64(i64::MIN),
            Value::Int64(-1),
            Value::Int64(0),
            Value::Int64(1),
            Value::Int64(i64::MAX),
            Value::UInt64(0),
            Value::UInt64(1),
            Value::UInt64(u64::MAX),
            Value::Float32(-f32::NAN),
            Value::Float32(f32::NEG_INFINITY),
            Value::Float32(-1.5),
            Value::Float32(-f32::MIN_POSITIVE),
            Value::Float32(-0.0),
            Value::Float32(0.0),
            Value::Float32(f32::MIN_POSITIVE),
            Value::Float32(1.5),
            Value::Float32(f32::INFINITY),
            Value::Float32(f32::NAN),
            Value::Float64(-f64::NAN),
            Value::Float64(f64::NEG_INFINITY),
            Value::Float64(-1.5),
            Value::Float64(-f64::MIN_POSITIVE),
            Value::Float64(-0.0),
            Value::Float64(0.0),
            Value::Float64(f64::MIN_POSITIVE),
            Value::Float64(1.5),
            Value::Float64(f64::INFINITY),
            Value::Float64(f64::NAN),
            Value::Timestamp(i64::MIN),
            Value::Timestamp(-1),
            Value::Timestamp(0),
            Value::Timestamp(1_700_000_000_000_000),
            Value::Timestamp(i64::MAX),
            Value::VarChar(String::new()),
            Value::VarChar("\u{0}".into()),
            Value::VarChar("A".into()),
            Value::VarChar("a".into()),
            Value::VarChar("a\u{0}b".into()),
            Value::VarChar("aa".into()),
            Value::VarChar("ab".into()),
            Value::VarChar("b".into()),
            Value::VarChar("\u{7f}".into()),
            Value::VarBytes(Vec::new()),
            Value::VarBytes(vec![0x00]),
            Value::VarBytes(vec![0x00, 0xFF]),
            Value::VarBytes(vec![0x01]),
            Value::VarBytes(vec![0xFF]),
            Value::VarBytes(vec![0xFF, 0x00]),
        ];

        let mut compared = 0usize;
        for a in &corpus {
            for b in &corpus {
                if std::mem::discriminant(a) != std::mem::discriminant(b) {
                    continue;
                }
                let expected = OrdValue(a.clone()).cmp(&OrdValue(b.clone()));
                let actual = enc(a.clone()).cmp(&enc(b.clone()));
                assert_eq!(
                    actual, expected,
                    "key bytes order {a:?} vs {b:?} as {actual:?} but the engine \
                     comparator says {expected:?}"
                );
                compared += 1;
            }
        }
        assert!(
            compared >= 400,
            "corpus degenerated to {compared} comparisons"
        );

        // NULL sorts last against every non-null value, and equals itself.
        for v in &corpus {
            assert_eq!(enc(v.clone()).cmp(&enc(Value::Null)), Ordering::Less);
        }
        assert_eq!(enc(Value::Null).cmp(&enc(Value::Null)), Ordering::Equal);
    }

    #[test]
    fn preserves_order_for_all_scalar_types_and_nulls_last() {
        // Bool
        assert!(enc(Value::Bool(false)) < enc(Value::Bool(true)));
        assert!(enc(Value::Bool(true)) < enc(Value::Null));

        // Int32
        let i32s = [i32::MIN, -1000, -1, 0, 1, 1000, i32::MAX];
        for w in i32s.windows(2) {
            assert!(enc(Value::Int32(w[0])) < enc(Value::Int32(w[1])));
        }
        assert!(enc(Value::Int32(i32::MAX)) < enc(Value::Null));

        // Int64 & Timestamp
        let i64s = [i64::MIN, -1_000_000, -1, 0, 1, 1_000_000, i64::MAX];
        for w in i64s.windows(2) {
            assert!(enc(Value::Int64(w[0])) < enc(Value::Int64(w[1])));
            assert!(enc(Value::Timestamp(w[0])) < enc(Value::Timestamp(w[1])));
        }
        assert!(enc(Value::Int64(i64::MAX)) < enc(Value::Null));

        // UInt64
        let u64s = [0u64, 1, 255, 256, u64::MAX / 2, u64::MAX];
        for w in u64s.windows(2) {
            assert!(enc(Value::UInt64(w[0])) < enc(Value::UInt64(w[1])));
        }
        assert!(enc(Value::UInt64(u64::MAX)) < enc(Value::Null));

        // Float32 & Float64: total order, so the two zeros are distinct and ordered.
        assert!(enc(Value::Float32(-0.0)) < enc(Value::Float32(0.0)));
        assert!(enc(Value::Float64(-0.0)) < enc(Value::Float64(0.0)));
        let f64s = [
            -f64::NAN,
            f64::NEG_INFINITY,
            -1e100,
            -1.0,
            -f64::MIN_POSITIVE,
            -0.0,
            0.0,
            f64::MIN_POSITIVE,
            1.0,
            1e100,
            f64::INFINITY,
            f64::NAN,
        ];
        for w in f64s.windows(2) {
            assert!(
                enc(Value::Float64(w[0])) < enc(Value::Float64(w[1])),
                "failed for {} < {}",
                w[0],
                w[1]
            );
        }
        let f32s = [
            -f32::NAN,
            f32::NEG_INFINITY,
            -1e30,
            -1.0,
            -f32::MIN_POSITIVE,
            -0.0,
            0.0,
            f32::MIN_POSITIVE,
            1.0,
            1e30,
            f32::INFINITY,
            f32::NAN,
        ];
        for w in f32s.windows(2) {
            assert!(
                enc(Value::Float32(w[0])) < enc(Value::Float32(w[1])),
                "failed for {} < {}",
                w[0],
                w[1]
            );
        }
        assert!(enc(Value::Float64(f64::NAN)) < enc(Value::Null));
        assert!(enc(Value::Float32(f32::NAN)) < enc(Value::Null));

        // VarChar / VarBytes with embedded NULs
        let bytes_list: &[&[u8]] = &[
            b"",
            b"\x00",
            b"\x00\x00",
            b"\x00\x01",
            b"\x01",
            b"a",
            b"a\x00",
            b"a\x00\x00",
            b"a\x00\x01",
            b"a\x00b",
            b"aa",
            b"ab",
            b"b",
            b"\xff",
            b"\xff\xff",
        ];
        for w in bytes_list.windows(2) {
            assert!(
                enc(Value::VarBytes(w[0].to_vec())) < enc(Value::VarBytes(w[1].to_vec())),
                "failed for {:?} < {:?}",
                w[0],
                w[1]
            );
        }
        assert!(enc(Value::VarBytes(vec![0xFF; 16])) < enc(Value::Null));
    }

    #[test]
    fn composite_prefix_and_scan_bounds_exclude_nulls() {
        let e1 = encode_index_entry(&[Value::Int64(5), Value::Int64(10)], RowId(1), 32768).unwrap();
        let e2 = encode_index_entry(&[Value::Int64(5), Value::Int64(20)], RowId(2), 32768).unwrap();
        let e3 = encode_index_entry(&[Value::Int64(5), Value::Null], RowId(3), 32768).unwrap();
        let e4 = encode_index_entry(&[Value::Int64(6), Value::Int64(1)], RowId(4), 32768).unwrap();
        assert!(e1 < e2 && e2 < e3 && e3 < e4);
        assert_eq!(decode_entry_row_id(&e2).unwrap(), RowId(2));

        // Float bounds are where the exclusive-bound encoding has to be exact: a `prefix`
        // whose bytes are all `0xFF` (the maximum total-order NaN) must not roll over into
        // the `NULL` tag's range, and the two zeros must bound each other.
        let neg_zero = encode_key_prefix(&[Value::Float64(-0.0)]);
        let pos_zero = encode_key_prefix(&[Value::Float64(0.0)]);
        assert!(neg_zero < pos_zero);
        // The exclusive upper bound for `< +0.0` must sit strictly above every `-0.0` entry
        // and at or below every `+0.0` entry, so it keeps -0.0 and drops +0.0.
        let bound = prefix_successor(&neg_zero).expect("a non-null prefix always has a successor");
        assert!(bound.as_slice() > neg_zero.as_slice());
        assert!(bound.as_slice() <= pos_zero.as_slice());
        // The largest value in total order is the positive NaN with every payload bit set; the
        // smallest is its negative counterpart (`u64::MAX` bits).
        let min_nan = encode_key_prefix(&[Value::Float64(f64::from_bits(u64::MAX))]);
        assert_eq!(min_nan, [TAG_NON_NULL, 0, 0, 0, 0, 0, 0, 0, 0]);
        let max_nan = encode_key_prefix(&[Value::Float64(f64::from_bits(0x7FFF_FFFF_FFFF_FFFF))]);
        assert_eq!(
            max_nan,
            [TAG_NON_NULL, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]
        );
        assert!(min_nan < neg_zero && pos_zero < max_nan);
        assert_eq!(
            prefix_successor(&max_nan).as_deref(),
            Some(&[TAG_NULL][..]),
            "the maximum total-order NaN's successor must be the NULLS LAST boundary"
        );
        assert!(max_nan < encode_key_prefix(&[Value::Null]));

        // a = 5 includes (5, 10), (5, 20), (5, NULL) but excludes (6, 1)
        let (lo, hi) = encode_scan_bounds(&[Value::Int64(5)], None, None).unwrap();
        let hi = hi.unwrap();
        assert!(e1 >= lo && e1 < hi);
        assert!(e2 >= lo && e2 < hi);
        assert!(e3 >= lo && e3 < hi);
        assert!(e4 >= hi);

        // a = 5 AND b > 10 includes (5, 20) and excludes (5, 10) and (5, NULL)
        let v10 = Value::Int64(10);
        let (lo, hi) = encode_scan_bounds(&[Value::Int64(5)], Some((&v10, false)), None).unwrap();
        let hi = hi.unwrap();
        assert!(e1 < lo);
        assert!(e2 >= lo && e2 < hi);
        assert!(e3 >= hi);

        // a = 5 AND b <= 10 includes (5, 10) and excludes (5, 20) and (5, NULL)
        let (lo, hi) = encode_scan_bounds(&[Value::Int64(5)], None, Some((&v10, true))).unwrap();
        let hi = hi.unwrap();
        assert!(e1 >= lo && e1 < hi);
        assert!(e2 >= hi);
        assert!(e3 >= hi);

        // Unsatisfiable range on MAX value returns None
        let vmax = Value::UInt64(u64::MAX);
        assert!(encode_scan_bounds(&[], Some((&vmax, false)), None).is_none());
    }

    #[test]
    fn enforces_max_index_key_len() {
        let max = max_index_key_len(8192);
        assert_eq!(max, (8192 - 128) / 4);
        let big = Value::VarBytes(vec![b'x'; max]);
        assert!(matches!(
            encode_index_entry(&[big], RowId(1), 8192),
            Err(Error::IndexKeyTooLarge { .. })
        ));
    }

    #[test]
    fn sort_key_column_matches_ordered_value_across_all_directions_and_null_modes() {
        use crate::exec::batch::{arrow_schema_from_types, rows_to_record_batch};
        use crate::types::DataType;

        let neg_nan = f64::from_bits(0xFFF8_0000_0000_0001);
        let schema = arrow_schema_from_types(&[
            ("f", DataType::Float64, true),
            ("s", DataType::VarChar, true),
        ]);
        let vals_f = [
            Value::Null,
            Value::Float64(neg_nan),
            Value::Float64(-0.0),
            Value::Float64(0.0),
            Value::Float64(f64::NAN),
        ];
        let vals_s = [
            Value::Null,
            Value::VarChar("".into()),
            Value::VarChar("a".into()),
            Value::VarChar("a\0".into()),
            Value::VarChar("ab".into()),
        ];
        let rows: Vec<Vec<Value>> = vals_f
            .iter()
            .zip(vals_s.iter())
            .map(|(f, s)| vec![f.clone(), s.clone()])
            .collect();
        let batch = rows_to_record_batch(&schema, &rows).unwrap();

        for (asc, nulls_first) in [(true, true), (true, false), (false, true), (false, false)] {
            // Float64 column check
            let mut col_keys = vec![Vec::new(); vals_f.len()];
            encode_sort_key_column(batch.column(0).as_ref(), asc, nulls_first, &mut col_keys)
                .unwrap();
            for (i, v) in vals_f.iter().enumerate() {
                let mut val_key = Vec::new();
                encode_value_ordered(v, asc, nulls_first, &mut val_key);
                assert_eq!(col_keys[i], val_key);
            }
            // Verify strict ordering
            let mut order: Vec<usize> = (0..vals_f.len()).collect();
            order.sort_by(|&a, &b| col_keys[a].cmp(&col_keys[b]));
            let expected = match (asc, nulls_first) {
                (true, true) => vec![0, 1, 2, 3, 4],
                (true, false) => vec![1, 2, 3, 4, 0],
                (false, true) => vec![0, 4, 3, 2, 1],
                (false, false) => vec![4, 3, 2, 1, 0],
            };
            assert_eq!(order, expected, "f64 asc={asc} nulls_first={nulls_first}");

            // VarChar column check (prefix & embedded NUL bytes)
            let mut s_keys = vec![Vec::new(); vals_s.len()];
            encode_sort_key_column(batch.column(1).as_ref(), asc, nulls_first, &mut s_keys)
                .unwrap();
            let mut s_order: Vec<usize> = (0..vals_s.len()).collect();
            s_order.sort_by(|&a, &b| s_keys[a].cmp(&s_keys[b]));
            assert_eq!(s_order, expected, "str asc={asc} nulls_first={nulls_first}");
        }
    }

    #[test]
    fn sort_key_column_rejects_row_key_length_mismatch() {
        let arr = Int64Array::from(vec![1i64, 2, 3]);
        let mut shorter = vec![Vec::new(); 2];
        assert!(matches!(
            encode_sort_key_column(&arr, true, false, &mut shorter),
            Err(Error::InvalidSchema(_))
        ));

        let mut longer = vec![Vec::new(); 4];
        assert!(matches!(
            encode_sort_key_column(&arr, true, false, &mut longer),
            Err(Error::InvalidSchema(_))
        ));

        let null_arr = arrow_array::NullArray::new(2);
        let mut longer_null = vec![Vec::new(); 3];
        assert!(matches!(
            encode_sort_key_column(&null_arr, true, false, &mut longer_null),
            Err(Error::InvalidSchema(_))
        ));
    }

    #[test]
    fn sort_key_column_parity_all_10_types_all_4_modes() {
        use arrow_array::{ArrayRef, NullArray};
        use std::sync::Arc;

        let neg_nan_f32 = f32::from_bits(0xFFC0_0001);
        let pos_nan_f32 = f32::NAN;
        let neg_nan_f64 = f64::from_bits(0xFFF8_0000_0000_0001);
        let pos_nan_f64 = f64::NAN;

        // Each entry is `(name, arrow_array, ascending_non_null_values_with_leading_null, strict_order)`.
        // Values are placed in canonical strictly ascending order after the leading `Value::Null`
        // (except `Null`, where all elements are equal).
        let cases: Vec<(&str, ArrayRef, Vec<Value>, bool)> = vec![
            (
                "Null",
                Arc::new(NullArray::new(4)),
                vec![Value::Null, Value::Null, Value::Null, Value::Null],
                false,
            ),
            (
                "Boolean",
                Arc::new(BooleanArray::from(vec![None, Some(false), Some(true)])),
                vec![Value::Null, Value::Bool(false), Value::Bool(true)],
                true,
            ),
            (
                "Int32",
                Arc::new(Int32Array::from(vec![
                    None,
                    Some(i32::MIN),
                    Some(-1),
                    Some(0),
                    Some(1),
                    Some(i32::MAX),
                ])),
                vec![
                    Value::Null,
                    Value::Int32(i32::MIN),
                    Value::Int32(-1),
                    Value::Int32(0),
                    Value::Int32(1),
                    Value::Int32(i32::MAX),
                ],
                true,
            ),
            (
                "Int64",
                Arc::new(Int64Array::from(vec![
                    None,
                    Some(i64::MIN),
                    Some(-1),
                    Some(0),
                    Some(1),
                    Some(i64::MAX),
                ])),
                vec![
                    Value::Null,
                    Value::Int64(i64::MIN),
                    Value::Int64(-1),
                    Value::Int64(0),
                    Value::Int64(1),
                    Value::Int64(i64::MAX),
                ],
                true,
            ),
            (
                "UInt64",
                Arc::new(UInt64Array::from(vec![
                    None,
                    Some(0),
                    Some(1),
                    Some(i64::MAX as u64),
                    Some(u64::MAX),
                ])),
                vec![
                    Value::Null,
                    Value::UInt64(0),
                    Value::UInt64(1),
                    Value::UInt64(i64::MAX as u64),
                    Value::UInt64(u64::MAX),
                ],
                true,
            ),
            (
                "Float32",
                Arc::new(Float32Array::from(vec![
                    None,
                    Some(neg_nan_f32),
                    Some(f32::NEG_INFINITY),
                    Some(-1.5),
                    Some(-0.0),
                    Some(0.0),
                    Some(1.5),
                    Some(f32::INFINITY),
                    Some(pos_nan_f32),
                ])),
                vec![
                    Value::Null,
                    Value::Float32(neg_nan_f32),
                    Value::Float32(f32::NEG_INFINITY),
                    Value::Float32(-1.5),
                    Value::Float32(-0.0),
                    Value::Float32(0.0),
                    Value::Float32(1.5),
                    Value::Float32(f32::INFINITY),
                    Value::Float32(pos_nan_f32),
                ],
                true,
            ),
            (
                "Float64",
                Arc::new(Float64Array::from(vec![
                    None,
                    Some(neg_nan_f64),
                    Some(f64::NEG_INFINITY),
                    Some(-1.5),
                    Some(-0.0),
                    Some(0.0),
                    Some(1.5),
                    Some(f64::INFINITY),
                    Some(pos_nan_f64),
                ])),
                vec![
                    Value::Null,
                    Value::Float64(neg_nan_f64),
                    Value::Float64(f64::NEG_INFINITY),
                    Value::Float64(-1.5),
                    Value::Float64(-0.0),
                    Value::Float64(0.0),
                    Value::Float64(1.5),
                    Value::Float64(f64::INFINITY),
                    Value::Float64(pos_nan_f64),
                ],
                true,
            ),
            (
                "Timestamp",
                Arc::new(TimestampMicrosecondArray::from(vec![
                    None,
                    Some(i64::MIN),
                    Some(-1),
                    Some(0),
                    Some(1_700_000_000_000_000),
                    Some(i64::MAX),
                ])),
                vec![
                    Value::Null,
                    Value::Timestamp(i64::MIN),
                    Value::Timestamp(-1),
                    Value::Timestamp(0),
                    Value::Timestamp(1_700_000_000_000_000),
                    Value::Timestamp(i64::MAX),
                ],
                true,
            ),
            (
                "Utf8View",
                Arc::new(StringViewArray::from(vec![
                    None,
                    Some(""),
                    Some("\0"),
                    Some("a"),
                    Some("a\0"),
                    Some("a\0b"),
                    Some("ab"),
                    Some("long_string_exceeding_12_byte_inline_view\0tail"),
                ])),
                vec![
                    Value::Null,
                    Value::VarChar("".into()),
                    Value::VarChar("\0".into()),
                    Value::VarChar("a".into()),
                    Value::VarChar("a\0".into()),
                    Value::VarChar("a\0b".into()),
                    Value::VarChar("ab".into()),
                    Value::VarChar("long_string_exceeding_12_byte_inline_view\0tail".into()),
                ],
                true,
            ),
            (
                "BinaryView",
                Arc::new(BinaryViewArray::from(vec![
                    None,
                    Some(b"".as_slice()),
                    Some(b"\x00".as_slice()),
                    Some(b"\x00\xff".as_slice()),
                    Some(b"a".as_slice()),
                    Some(b"a\x00".as_slice()),
                    Some(b"ab".as_slice()),
                    Some(b"\xff".as_slice()),
                    Some(b"\xff\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff".as_slice()),
                ])),
                vec![
                    Value::Null,
                    Value::VarBytes(b"".to_vec()),
                    Value::VarBytes(b"\x00".to_vec()),
                    Value::VarBytes(b"\x00\xff".to_vec()),
                    Value::VarBytes(b"a".to_vec()),
                    Value::VarBytes(b"a\x00".to_vec()),
                    Value::VarBytes(b"ab".to_vec()),
                    Value::VarBytes(b"\xff".to_vec()),
                    Value::VarBytes(
                        b"\xff\x00\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff\xff".to_vec(),
                    ),
                ],
                true,
            ),
        ];

        assert_eq!(cases.len(), 10);

        for (name, arr, vals, strict_order) in &cases {
            let n = vals.len();
            assert_eq!(arr.len(), n);
            for (asc, nulls_first) in [(true, true), (true, false), (false, true), (false, false)] {
                let mut col_keys = vec![Vec::new(); n];
                encode_sort_key_column(arr.as_ref(), asc, nulls_first, &mut col_keys).unwrap();
                for (i, v) in vals.iter().enumerate() {
                    let mut expected_bytes = Vec::new();
                    encode_value_ordered(v, asc, nulls_first, &mut expected_bytes);
                    assert_eq!(
                        col_keys[i], expected_bytes,
                        "mismatch for {name} row {i} asc={asc} nulls_first={nulls_first}"
                    );
                }

                if *strict_order {
                    let expected_idx: Vec<usize> = match (asc, nulls_first) {
                        (true, true) => (0..n).collect(),
                        (true, false) => (1..n).chain(std::iter::once(0)).collect(),
                        (false, true) => std::iter::once(0).chain((1..n).rev()).collect(),
                        (false, false) => (1..n).rev().chain(std::iter::once(0)).collect(),
                    };
                    for w in expected_idx.windows(2) {
                        assert!(
                            col_keys[w[0]] < col_keys[w[1]],
                            "strict order failed for {name} asc={asc} nulls_first={nulls_first}: {:?} !< {:?}",
                            vals[w[0]],
                            vals[w[1]]
                        );
                    }
                } else {
                    for k in &col_keys {
                        assert_eq!(k, &col_keys[0]);
                    }
                }
            }
        }
    }

    #[test]
    fn sort_key_column_sliced_arrays_match_ordered_value() {
        use arrow_array::{ArrayRef, NullArray};
        use std::sync::Arc;

        let neg_nan_f32 = f32::from_bits(0xFFC0_0001);
        let neg_nan_f64 = f64::from_bits(0xFFF8_0000_0000_0001);

        let cases: Vec<(&str, ArrayRef, Vec<Value>)> = vec![
            ("Null", Arc::new(NullArray::new(7)), vec![Value::Null; 7]),
            (
                "Boolean",
                Arc::new(BooleanArray::from(vec![
                    Some(true),
                    None,
                    Some(false),
                    None,
                    Some(true),
                    Some(false),
                    Some(true),
                ])),
                vec![
                    Value::Bool(true),
                    Value::Null,
                    Value::Bool(false),
                    Value::Null,
                    Value::Bool(true),
                    Value::Bool(false),
                    Value::Bool(true),
                ],
            ),
            (
                "Int32",
                Arc::new(Int32Array::from(vec![
                    Some(10),
                    Some(20),
                    Some(i32::MIN),
                    None,
                    Some(0),
                    Some(i32::MAX),
                    Some(-5),
                ])),
                vec![
                    Value::Int32(10),
                    Value::Int32(20),
                    Value::Int32(i32::MIN),
                    Value::Null,
                    Value::Int32(0),
                    Value::Int32(i32::MAX),
                    Value::Int32(-5),
                ],
            ),
            (
                "Int64",
                Arc::new(Int64Array::from(vec![
                    Some(1),
                    None,
                    Some(i64::MAX),
                    Some(-1),
                    None,
                    Some(i64::MIN),
                    Some(99),
                ])),
                vec![
                    Value::Int64(1),
                    Value::Null,
                    Value::Int64(i64::MAX),
                    Value::Int64(-1),
                    Value::Null,
                    Value::Int64(i64::MIN),
                    Value::Int64(99),
                ],
            ),
            (
                "UInt64",
                Arc::new(UInt64Array::from(vec![
                    Some(7),
                    Some(8),
                    Some(0),
                    Some(u64::MAX),
                    None,
                    Some(42),
                    Some(99),
                ])),
                vec![
                    Value::UInt64(7),
                    Value::UInt64(8),
                    Value::UInt64(0),
                    Value::UInt64(u64::MAX),
                    Value::Null,
                    Value::UInt64(42),
                    Value::UInt64(99),
                ],
            ),
            (
                "Float32",
                Arc::new(Float32Array::from(vec![
                    Some(9.0),
                    Some(-9.0),
                    Some(-0.0),
                    Some(0.0),
                    Some(neg_nan_f32),
                    None,
                    Some(f32::NAN),
                ])),
                vec![
                    Value::Float32(9.0),
                    Value::Float32(-9.0),
                    Value::Float32(-0.0),
                    Value::Float32(0.0),
                    Value::Float32(neg_nan_f32),
                    Value::Null,
                    Value::Float32(f32::NAN),
                ],
            ),
            (
                "Float64",
                Arc::new(Float64Array::from(vec![
                    Some(9.0),
                    Some(-9.0),
                    Some(neg_nan_f64),
                    Some(-0.0),
                    None,
                    Some(0.0),
                    Some(f64::NAN),
                ])),
                vec![
                    Value::Float64(9.0),
                    Value::Float64(-9.0),
                    Value::Float64(neg_nan_f64),
                    Value::Float64(-0.0),
                    Value::Null,
                    Value::Float64(0.0),
                    Value::Float64(f64::NAN),
                ],
            ),
            (
                "Timestamp",
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(100),
                    Some(200),
                    Some(i64::MIN),
                    None,
                    Some(0),
                    Some(i64::MAX),
                    Some(300),
                ])),
                vec![
                    Value::Timestamp(100),
                    Value::Timestamp(200),
                    Value::Timestamp(i64::MIN),
                    Value::Null,
                    Value::Timestamp(0),
                    Value::Timestamp(i64::MAX),
                    Value::Timestamp(300),
                ],
            ),
            (
                "Utf8View",
                Arc::new(StringViewArray::from(vec![
                    Some("prefix0"),
                    Some("prefix1"),
                    Some("a\0b"),
                    None,
                    Some("long_out_of_line_view_string_0123456789"),
                    Some(""),
                    Some("tail"),
                ])),
                vec![
                    Value::VarChar("prefix0".into()),
                    Value::VarChar("prefix1".into()),
                    Value::VarChar("a\0b".into()),
                    Value::Null,
                    Value::VarChar("long_out_of_line_view_string_0123456789".into()),
                    Value::VarChar("".into()),
                    Value::VarChar("tail".into()),
                ],
            ),
            (
                "BinaryView",
                Arc::new(BinaryViewArray::from(vec![
                    Some(b"p0".as_slice()),
                    Some(b"p1".as_slice()),
                    Some(b"\x00\xff".as_slice()),
                    Some(b"\xff\xff\x00\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a".as_slice()),
                    None,
                    Some(b"".as_slice()),
                    Some(b"end".as_slice()),
                ])),
                vec![
                    Value::VarBytes(b"p0".to_vec()),
                    Value::VarBytes(b"p1".to_vec()),
                    Value::VarBytes(b"\x00\xff".to_vec()),
                    Value::VarBytes(
                        b"\xff\xff\x00\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a".to_vec(),
                    ),
                    Value::Null,
                    Value::VarBytes(b"".to_vec()),
                    Value::VarBytes(b"end".to_vec()),
                ],
            ),
        ];

        for (name, arr, vals) in &cases {
            let sliced = arr.slice(2, 4);
            for (asc, nulls_first) in [(true, true), (true, false), (false, true), (false, false)] {
                let mut col_keys = vec![Vec::new(); 4];
                encode_sort_key_column(sliced.as_ref(), asc, nulls_first, &mut col_keys).unwrap();
                for i in 0..4 {
                    let mut expected = Vec::new();
                    encode_value_ordered(&vals[2 + i], asc, nulls_first, &mut expected);
                    assert_eq!(
                        col_keys[i], expected,
                        "sliced(2, 4) mismatch for {name} idx={i} asc={asc} nulls_first={nulls_first}"
                    );
                }
            }
        }
    }

    #[test]
    fn composite_varbytes_desc_int64_asc_prefix_free_with_nuls_and_0xff() {
        use std::cmp::Ordering;

        let byte_vals: Vec<Option<&[u8]>> = vec![
            None,
            Some(b""),
            Some(b"\x00"),
            Some(b"a"),
            Some(b"a\x00"),
            Some(b"ab"),
            Some(b"\xff"),
        ];
        let int_vals: Vec<Option<i64>> =
            vec![None, Some(i64::MIN), Some(-1), Some(0), Some(i64::MAX)];

        let mut col0_raw = Vec::new();
        let mut col1_raw = Vec::new();
        for &b in &byte_vals {
            for &n in &int_vals {
                col0_raw.push(b);
                col1_raw.push(n);
            }
        }
        let num_rows = col0_raw.len();
        let arr0 = BinaryViewArray::from(col0_raw.clone());
        let arr1 = Int64Array::from(col1_raw.clone());

        for (nf0, nf1) in [(false, false), (true, false), (false, true), (true, true)] {
            let mut col_keys = vec![Vec::new(); num_rows];
            encode_sort_key_column(&arr0, false, nf0, &mut col_keys).unwrap();
            encode_sort_key_column(&arr1, true, nf1, &mut col_keys).unwrap();

            // Verify byte-for-byte parity with scalar `encode_value_ordered`.
            for i in 0..num_rows {
                let mut expected = Vec::new();
                let v0 = col0_raw[i].map_or(Value::Null, |b| Value::VarBytes(b.to_vec()));
                let v1 = col1_raw[i].map_or(Value::Null, Value::Int64);
                encode_value_ordered(&v0, false, nf0, &mut expected);
                encode_value_ordered(&v1, true, nf1, &mut expected);
                assert_eq!(col_keys[i], expected);
            }

            // Exhaustive all-pairs verification of composite `(VarBytes DESC, Int64 ASC)` order.
            for i in 0..num_rows {
                for j in 0..num_rows {
                    let cmp0 = match (col0_raw[i], col0_raw[j]) {
                        (None, None) => Ordering::Equal,
                        (None, Some(_)) => {
                            if nf0 {
                                Ordering::Less
                            } else {
                                Ordering::Greater
                            }
                        }
                        (Some(_), None) => {
                            if nf0 {
                                Ordering::Greater
                            } else {
                                Ordering::Less
                            }
                        }
                        (Some(a), Some(b)) => b.cmp(a), // DESC
                    };
                    let cmp1 = match (col1_raw[i], col1_raw[j]) {
                        (None, None) => Ordering::Equal,
                        (None, Some(_)) => {
                            if nf1 {
                                Ordering::Less
                            } else {
                                Ordering::Greater
                            }
                        }
                        (Some(_), None) => {
                            if nf1 {
                                Ordering::Greater
                            } else {
                                Ordering::Less
                            }
                        }
                        (Some(a), Some(b)) => a.cmp(&b), // ASC
                    };
                    let expected_ord = cmp0.then(cmp1);
                    let actual_ord = col_keys[i].cmp(&col_keys[j]);
                    assert_eq!(
                        actual_ord, expected_ord,
                        "composite order mismatch (nf0={nf0}, nf1={nf1}) for ({:?}, {:?}) vs ({:?}, {:?})",
                        col0_raw[i], col1_raw[i], col0_raw[j], col1_raw[j]
                    );
                }
            }
        }
    }
}
