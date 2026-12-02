//! Synchronous Hash Join and Nested-Loop Join operators with SQL NULL-key semantics
//! and exact numeric join keys.

use std::cmp::Ordering;
use std::collections::HashMap;

use crate::error::Result;
use crate::sql::binder::JoinKind;
use crate::sql::expr::{BoundExpr, eval_expr, eval_predicate, sql_compare};
use crate::sql::types::{SqlNumber, value_data_type};
use crate::types::{DataType, OrdValue, Value};

#[allow(clippy::too_many_arguments)]
pub fn execute_hash_join(
    left_rows: Vec<Vec<Value>>,
    right_rows: Vec<Vec<Value>>,
    kind: JoinKind,
    _left_width: usize,
    right_width: usize,
    left_keys: &[BoundExpr],
    right_keys: &[BoundExpr],
    residual_on: Option<&BoundExpr>,
    params: &[Value],
) -> Result<Vec<Vec<Value>>> {
    let mut hash_table: HashMap<Vec<OrdValue>, Vec<usize>> =
        HashMap::with_capacity(right_rows.len());
    let mut right_families = None;
    let mut mixed_families = false;
    for (r_idx, r_row) in right_rows.iter().enumerate() {
        let mut key = Vec::with_capacity(right_keys.len());
        if evaluate_hash_key(&mut key, right_keys, r_row, params)? {
            let families = right_families.get_or_insert_with(|| {
                key.iter()
                    .map(|value| key_family(&value.0))
                    .collect::<Vec<_>>()
            });
            mixed_families |= !has_families(&key, families);
            hash_table.entry(key).or_default().push(r_idx);
        }
    }

    let mut out = Vec::new();
    let mut probe_key = Vec::with_capacity(left_keys.len());
    let mut scalar_matches = Vec::new();

    for l_row in left_rows {
        let matches: &[usize] = if !evaluate_hash_key(&mut probe_key, left_keys, &l_row, params)? {
            &[]
        } else if mixed_families
            || right_families
                .as_ref()
                .is_some_and(|families| !has_families(&probe_key, families))
        {
            // A runtime key can have different types across rows, such as a
            // CASE returning either a timestamp or a string. In this case SQL
            // comparisons may coerce or reject a pair that a hash lookup misses.
            scalar_matches.clear();
            for (r_idx, r_row) in right_rows.iter().enumerate() {
                if keys_match(&probe_key, right_keys, r_row, params)? {
                    scalar_matches.push(r_idx);
                }
            }
            scalar_matches.as_slice()
        } else {
            hash_table.get(&probe_key).map_or(&[], Vec::as_slice)
        };
        let mut matched_any = false;
        for &r_idx in matches {
            let mut combined = Vec::with_capacity(l_row.len() + right_width);
            combined.extend_from_slice(&l_row);
            combined.extend_from_slice(&right_rows[r_idx]);
            let ok = match residual_on {
                Some(pred) => eval_predicate(pred, &combined, params)?,
                None => true,
            };
            if ok {
                matched_any = true;
                out.push(combined);
            }
        }

        if !matched_any && kind == JoinKind::Left {
            let mut combined = Vec::with_capacity(l_row.len() + right_width);
            combined.extend(l_row);
            combined.resize(combined.len() + right_width, Value::Null);
            out.push(combined);
        }
    }

    Ok(out)
}

#[allow(clippy::too_many_arguments)]
pub fn execute_nested_loop_join(
    left_rows: Vec<Vec<Value>>,
    right_rows: Vec<Vec<Value>>,
    kind: JoinKind,
    _left_width: usize,
    right_width: usize,
    on: Option<&BoundExpr>,
    params: &[Value],
) -> Result<Vec<Vec<Value>>> {
    let mut out = Vec::new();
    for l_row in left_rows {
        let mut matched_any = false;
        for r_row in &right_rows {
            let mut combined = Vec::with_capacity(l_row.len() + right_width);
            combined.extend_from_slice(&l_row);
            combined.extend_from_slice(r_row);
            let ok = match on {
                Some(pred) => eval_predicate(pred, &combined, params)?,
                None => true,
            };
            if ok {
                matched_any = true;
                out.push(combined);
            }
        }
        if !matched_any && kind == JoinKind::Left {
            let mut combined = Vec::with_capacity(l_row.len() + right_width);
            combined.extend(l_row);
            combined.resize(combined.len() + right_width, Value::Null);
            out.push(combined);
        }
    }
    Ok(out)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum KeyFamily {
    Numeric,
    Other(DataType),
}

fn key_family(value: &Value) -> KeyFamily {
    match value {
        Value::Int32(_)
        | Value::Int64(_)
        | Value::UInt64(_)
        | Value::Float32(_)
        | Value::Float64(_) => KeyFamily::Numeric,
        other => KeyFamily::Other(value_data_type(other).expect("join keys exclude NULL")),
    }
}

fn has_families(key: &[OrdValue], expected: &[KeyFamily]) -> bool {
    key.iter()
        .zip(expected)
        .all(|(value, family)| key_family(&value.0) == *family)
}

fn evaluate_hash_key(
    key: &mut Vec<OrdValue>,
    expressions: &[BoundExpr],
    row: &[Value],
    params: &[Value],
) -> Result<bool> {
    key.clear();
    for expr in expressions {
        let value = eval_expr(expr, row, params)?;
        if matches!(value, Value::Null) {
            return Ok(false);
        }
        let normalized = SqlNumber::from_value(&value).map_or(value, SqlNumber::canonical_value);
        key.push(OrdValue(normalized));
    }
    Ok(true)
}

fn keys_match(
    probe_key: &[OrdValue],
    right_keys: &[BoundExpr],
    right_row: &[Value],
    params: &[Value],
) -> Result<bool> {
    for (left_key, right_expr) in probe_key.iter().zip(right_keys) {
        let right_key = eval_expr(right_expr, right_row, params)?;
        if sql_compare(&left_key.0, &right_key)? != Some(Ordering::Equal) {
            return Ok(false);
        }
    }
    Ok(true)
}
