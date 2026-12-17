//! Equality and short-circuit semantics shared by RAM, Grace and incremental joins.
use super::keys::JoinLayout;
use crate::error::Result;
use crate::exec::vec_expr::{ColumnarValue, VecExpr};
use crate::index::key::encode_value;
use crate::sql::expr::sql_compare;
use crate::sql::types::{SqlNumber, value_data_type};
use crate::types::{DataType, Value};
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
        other => value_data_type(other).map(KeyFamily::Other),
    }
}

/// Encode a single canonical join-key component into `out`:
/// - `NULL` -> returns `false` if `!null_safe`, else pushes `0x00` and returns `true`.
/// - Any numeric (`Int32`, `Int64`, `UInt64`, `Float32`, `Float64`) -> normalized via
///   `SqlNumber::canonical_value()` so cross-numeric keys hash identically while preserving
///   exact `total_cmp` identity for `-0.0`, `+0.0`, `NaN`, and `u64::MAX`!
/// - Non-numeric -> tag `0x20` + `encode_value`.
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
    } else {
        out.push(0x20);
        if tagged {
            out.push(value_data_type(val).expect("non-null family") as u8);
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
        #[cfg(test)]
        crate::exec::profile::observe(|p| {
            p.encoded_rows += 1;
            *p.bytes.entry("encoded").or_default() += buf.len();
        });
        Ok(true)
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
        (Some(a), Some(b)) if a == b => Comparison::Fixed(a),
        (Some(Timestamp), _) | (_, Some(Timestamp)) => Comparison::Deferred,
        (None, _) | (_, None) => Comparison::Tagged,
        _ => Comparison::Deferred,
    }
}
