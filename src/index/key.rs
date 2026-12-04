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
    RecordBatch, StringViewArray, TimestampMicrosecondArray, UInt64Array,
};
use arrow_schema::{DataType as ArrowDataType, TimeUnit};

use crate::error::{Error, Result};
use crate::types::{RowId, Value};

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
    debug_assert_eq!(array.len(), row_keys.len());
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
                    encode_ordered_bytes(a.value(i), k);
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

/// Prefix-free order-preserving byte encoding: escape `0x00 -> 0x00 0xFF`, terminate with `0x00 0x00`.
fn encode_ordered_bytes(bytes: &[u8], out: &mut Vec<u8>) {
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

/// Encode a tuple of indexed column values (without the trailing `RowId`).
pub fn encode_key_prefix(values: &[Value]) -> Vec<u8> {
    let mut out = Vec::with_capacity(values.len() * 10);
    for v in values {
        encode_value(v, &mut out);
    }
    out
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
) -> Option<(Vec<u8>, Option<Vec<u8>>)> {
    if eq_prefix.iter().any(|v| matches!(v, Value::Null)) {
        return None;
    }
    let base = encode_key_prefix(eq_prefix);

    let lower = match range_lower {
        Some((val, inclusive)) => {
            if matches!(val, Value::Null) {
                return None;
            }
            let mut p = base.clone();
            encode_value(val, &mut p);
            if inclusive { p } else { prefix_successor(&p)? }
        }
        None if range_upper.is_some() => {
            let mut p = base.clone();
            p.push(TAG_NON_NULL);
            p
        }
        None => base.clone(),
    };

    let upper = match range_upper {
        Some((val, inclusive)) => {
            if matches!(val, Value::Null) {
                return None;
            }
            let mut p = base.clone();
            encode_value(val, &mut p);
            if inclusive {
                prefix_successor(&p)
            } else {
                Some(p)
            }
        }
        None if range_lower.is_some() => {
            let mut p = base.clone();
            p.push(TAG_NULL);
            Some(p)
        }
        None => prefix_successor(&base),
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
}
