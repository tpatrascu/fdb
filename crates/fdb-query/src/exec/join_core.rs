//! Equality and short-circuit semantics shared by RAM, Grace and incremental joins.
use super::keys::JoinLayout;
use crate::error::Result;
use crate::exec::vec_expr::{ColumnarValue, VecExpr};
use crate::index::key::encode_value;
use crate::sql::expr::sql_compare;
use crate::sql::types::{SqlNumber, value_data_type};
use crate::types::{DataType, Value};
use arrow_array::{Array, Int32Array, Int64Array, UInt64Array};
use std::cmp::Ordering;

pub(crate) fn conjuncts(mut terms: Vec<VecExpr>) -> Option<VecExpr> {
    match terms.len() {
        0 => None,
        1 => terms.pop(),
        _ => Some(VecExpr::AndChain(terms).compile()),
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum KeyFamily {
    Numeric,
    Other(DataType),
}

#[inline]
fn key_family(value: &Value) -> Option<KeyFamily> {
    match value {
        Value::Null => None,
        Value::Int32(_)
        | Value::Int64(_)
        | Value::UInt64(_)
        | Value::Float32(_)
        | Value::Float64(_) => Some(KeyFamily::Numeric),
        Value::List { elem, depth, .. } if elem.is_numeric() => {
            Some(KeyFamily::Other(DataType::List {
                elem: crate::types::ScalarType::Float64,
                depth: *depth,
            }))
        }
        other => value_data_type(other).map(KeyFamily::Other),
    }
}

/// Encode a single canonical join-key component into `out`:
/// - `NULL` -> returns `false` if `!null_safe`, else pushes `0x00` and returns `true`.
/// - Any numeric (`Int32`, `Int64`, `UInt64`, `Float32`, `Float64`) -> normalized via
///   `SqlNumber::canonical_value()` so cross-numeric keys hash identically while preserving
///   exact `total_cmp` identity for `-0.0`, `+0.0`, `NaN`, and `u64::MAX`!
/// - `List` -> tag `0x21` + depth byte + elements (`0x01` NULL element, `0x10..=0x12` numeric,
///   `0x20` non-numeric scalar, `0x21` nested list) + `0x00` terminator.
/// - Non-numeric scalar -> tag `0x20` + optional `DataType::encode` + `encode_value`.
#[inline]
pub(crate) fn encode_join_key_value(
    val: &Value,
    null_safe: bool,
    out: &mut Vec<u8>,
    tagged: bool,
) -> bool {
    if matches!(val, Value::Null) {
        if null_safe {
            out.push(0x00);
            return true;
        }
        return false;
    }
    if let Some(num) = SqlNumber::from_value(val) {
        match num.canonical_value() {
            Value::Int64(n) => {
                out.push(0x10);
                out.extend_from_slice(&n.to_be_bytes());
            }
            Value::UInt64(n) => {
                out.push(0x11);
                out.extend_from_slice(&n.to_be_bytes());
            }
            Value::Float64(f) => {
                out.push(0x12);
                out.extend_from_slice(&f.to_bits().to_be_bytes());
            }
            _ => unreachable!(),
        }
    } else if let Value::List { depth, values, .. } = val {
        out.push(0x21);
        out.push(depth.get());
        for item in values {
            if matches!(item, Value::Null) {
                out.push(0x01);
            } else {
                let encoded = encode_join_key_value(item, true, out, tagged);
                debug_assert!(encoded);
            }
        }
        out.push(0x00);
    } else {
        out.push(0x20);
        if tagged {
            value_data_type(val).expect("non-null family").encode(out);
        }
        encode_value(val, out);
    }
    true
}

/// Encode row `row_idx` across evaluated `key_cols` into `buf`.
/// Returns `Ok(false)` if any non-`null_safe` key is `NULL` (row cannot match via equi-key).
pub(crate) fn encode_join_row_key(
    key_cols: &[ColumnarValue],
    null_safe: &[bool],
    row_idx: usize,
    buf: &mut Vec<u8>,
    families_out: Option<&mut Vec<Option<KeyFamily>>>,
) -> Result<bool> {
    JoinLayout::canonical(null_safe).encode(key_cols, row_idx, buf, families_out)
}

impl JoinLayout<'_> {
    #[inline]
    pub(crate) fn encode(
        self,
        key_cols: &[ColumnarValue],
        row_idx: usize,
        buf: &mut Vec<u8>,
        families_out: Option<&mut Vec<Option<KeyFamily>>>,
    ) -> Result<bool> {
        buf.clear();
        let mut fam_out = families_out;
        for (k, col) in key_cols.iter().enumerate() {
            let v = col.value_at(row_idx)?;
            let ns = self.null_safe.get(k).copied().unwrap_or(false);
            if !encode_join_key_value(&v, ns, buf, self.tagged) {
                return Ok(false);
            }
            if let Some(fams) = fam_out.as_deref_mut() {
                fams.push(key_family(&v));
            }
        }
        #[cfg(any(test, feature = "test-hooks"))]
        crate::exec::profile::observe(|p| {
            p.encoded_rows += 1;
            *p.bytes.entry("encoded").or_default() += buf.len();
        });
        Ok(true)
    }
}

/// The single Int32, Int64 or UInt64 key column of a join.
enum FixedJoinKeys<'a> {
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    UInt64(&'a UInt64Array),
}

impl<'a> FixedJoinKeys<'a> {
    fn new(key_cols: &'a [ColumnarValue]) -> Option<Self> {
        #[cfg(any(test, feature = "test-hooks"))]
        if crate::exec::profile::reference() {
            return None;
        }
        let [ColumnarValue::Array(array)] = key_cols else {
            return None;
        };
        let any = array.as_any();
        any.downcast_ref()
            .map(Self::Int64)
            .or_else(|| any.downcast_ref().map(Self::Int32))
            .or_else(|| any.downcast_ref().map(Self::UInt64))
    }

    /// The tag and big-endian payload that [`encode_join_key_value`] writes for this row.
    #[inline]
    fn canonical(&self, row: usize) -> Option<(u8, u64)> {
        let signed = |value: i64| (0x10, value as u64);
        match self {
            Self::Int32(a) => a.is_valid(row).then(|| signed(i64::from(a.value(row)))),
            Self::Int64(a) => a.is_valid(row).then(|| signed(a.value(row))),
            Self::UInt64(a) => a.is_valid(row).then(|| {
                let value = a.value(row);
                (
                    if i64::try_from(value).is_ok() {
                        0x10
                    } else {
                        0x11
                    },
                    value,
                )
            }),
        }
    }
}

/// Canonical key bytes of one batch, for routing rows to Grace partitions. A single
/// fixed-width integer column is read straight from its Arrow values. Its bytes are identical
/// to the general encoding, so both sides and every depth agree whatever their column types.
pub(crate) struct JoinRowEncoder<'a> {
    key_cols: &'a [ColumnarValue],
    null_safe: &'a [bool],
    fixed: Option<FixedJoinKeys<'a>>,
    buf: &'a mut Vec<u8>,
}

impl<'a> JoinRowEncoder<'a> {
    pub(crate) fn new(
        key_cols: &'a [ColumnarValue],
        null_safe: &'a [bool],
        buf: &'a mut Vec<u8>,
    ) -> Self {
        Self {
            key_cols,
            null_safe,
            fixed: FixedJoinKeys::new(key_cols),
            buf,
        }
    }

    /// Key bytes of `row`, or `None` when an ordinary NULL keeps it from matching.
    #[inline]
    pub(crate) fn encode(
        &mut self,
        row: usize,
        families: Option<&mut Vec<Option<KeyFamily>>>,
    ) -> Result<Option<&[u8]>> {
        let Some(fixed) = &self.fixed else {
            let encoded =
                encode_join_row_key(self.key_cols, self.null_safe, row, self.buf, families)?;
            return Ok(encoded.then_some(self.buf.as_slice()));
        };
        self.buf.clear();
        let key = fixed.canonical(row);
        match key {
            Some((tag, payload)) => {
                self.buf.push(tag);
                self.buf.extend_from_slice(&payload.to_be_bytes());
            }
            None if self.null_safe.first() == Some(&true) => self.buf.push(0x00),
            None => return Ok(None),
        }
        if let Some(families) = families {
            families.push(key.map(|_| KeyFamily::Numeric));
        }
        Ok(Some(self.buf))
    }
}

pub(crate) fn fallback_keys_equal(
    probe: &[Value],
    build: &[ColumnarValue],
    row: usize,
    null_safe: &[bool],
) -> Result<bool> {
    if probe.len() != build.len() || probe.len() != null_safe.len() {
        return Err(crate::error::Error::InvalidSchema(
            "join key arity mismatch".into(),
        ));
    }
    // A build row with a later ordinary NULL never enters the hash index.
    // The fallback walks raw rows, so it must enforce that same gate first.
    for ((pv, col), &safe) in probe.iter().zip(build).zip(null_safe) {
        if !safe
            && (matches!(pv, Value::Null)
                || match col {
                    ColumnarValue::Array(a) => a.is_null(row),
                    ColumnarValue::Scalar(v) => matches!(v, Value::Null),
                    ColumnarValue::Dynamic(values) => matches!(values[row], Value::Null),
                })
        {
            return Ok(false);
        }
    }
    for (k, pv) in probe.iter().enumerate() {
        let rv = build[k].value_at(row)?;
        match (pv, &rv) {
            (Value::Null, Value::Null) if null_safe[k] => {}
            (Value::Null, _) | (_, Value::Null) => return Ok(false),
            (l, r) if sql_compare(l, r)? != Some(Ordering::Equal) => return Ok(false),
            _ => {}
        }
    }
    Ok(true)
}

/// Text cannot be normalized against a timestamp until a real pair exists.
/// Such joins use a non-null candidate bucket and compare the original
/// expressions in key order. Unknown families otherwise need tagged bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Comparison {
    Fixed(DataType),
    Tagged,
    Deferred,
}

pub(crate) fn resolve_join_key_pair(l: Option<DataType>, r: Option<DataType>) -> Comparison {
    use DataType::*;
    let numeric = |ty| matches!(ty, Int32 | Int64 | UInt64 | Float32 | Float64);
    match (l, r) {
        (Some(a), Some(b)) if numeric(a) && numeric(b) => Comparison::Fixed(Float64),
        (
            Some(List {
                elem: e1,
                depth: d1,
            }),
            Some(List {
                elem: e2,
                depth: d2,
            }),
        ) if d1 == d2 && e1.is_numeric() && e2.is_numeric() => Comparison::Fixed(List {
            elem: crate::types::ScalarType::Float64,
            depth: d1,
        }),
        (Some(a), Some(b)) if a == b => Comparison::Fixed(a),
        (Some(Timestamp), _) | (_, Some(Timestamp)) => Comparison::Deferred,
        (None, _) | (_, None) => Comparison::Tagged,
        _ => Comparison::Deferred,
    }
}

#[test]
fn fixed_join_keys_route_with_the_general_encoding() {
    use std::sync::Arc;
    let columns: [arrow_array::ArrayRef; 3] = [
        Arc::new(Int32Array::from(vec![
            Some(i32::MIN),
            None,
            Some(-1),
            Some(7),
        ])),
        Arc::new(Int64Array::from(vec![
            Some(i64::MIN),
            None,
            Some(-1),
            Some(7),
        ])),
        Arc::new(UInt64Array::from(vec![
            Some(u64::MAX),
            None,
            Some(i64::MAX as u64 + 1),
            Some(7),
        ])),
    ];
    for column in columns {
        let cols = [ColumnarValue::Array(column)];
        for null_safe in [[false], [true]] {
            let mut buf = Vec::new();
            let mut encoder = JoinRowEncoder::new(&cols, &null_safe, &mut buf);
            assert!(encoder.fixed.is_some());
            for row in 0..4 {
                let (mut general, mut expected, mut actual) = (Vec::new(), Vec::new(), Vec::new());
                let encoded =
                    encode_join_row_key(&cols, &null_safe, row, &mut general, Some(&mut expected))
                        .unwrap();
                let key = encoder.encode(row, Some(&mut actual)).unwrap();
                assert_eq!(key, encoded.then_some(general.as_slice()));
                assert_eq!(actual, expected);
            }
        }
    }
}
