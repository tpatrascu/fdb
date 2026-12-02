//! Synchronous Hash Join and Nested-Loop Join operators with SQL NULL-key semantics
//! and exact numeric join keys.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use crate::db::OwnedTransaction;
use crate::error::{Error, Result};
use crate::index::key::encode_scan_bounds;
use crate::sql::binder::JoinKind;
use crate::sql::expr::{BoundExpr, eval_expr, eval_predicate, sql_compare};
use crate::sql::types::{SqlNumber, coerce_value, numeric_comparison_pivot, value_data_type};
use crate::types::{DataType, IndexId, OrdValue, RowId, TableId, Value};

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

/// Coerce a runtime value to an index column's exact `DataType` for equality probing.
/// Returns `Ok(None)` if `val` is `NULL` or mathematically impossible to equal any value of `col_type`.
pub(crate) fn coerce_index_eq_value(val: Value, col_type: DataType) -> Result<Option<Value>> {
    if matches!(val, Value::Null) {
        return Ok(None);
    }
    if matches!(
        col_type,
        DataType::Int32 | DataType::Int64 | DataType::UInt64 | DataType::Float32 | DataType::Float64
    ) {
        let Some((pivot, order)) = numeric_comparison_pivot(&val, col_type) else {
            return Err(Error::SqlExec(format!(
                "cannot compare {} and {}",
                col_type.name(),
                val.type_name()
            )));
        };
        return Ok((order == Ordering::Equal).then_some(pivot));
    }
    if col_type == DataType::Timestamp {
        return match val {
            v @ Value::Timestamp(_) => Ok(Some(v)),
            v @ Value::VarChar(_) => Ok(Some(coerce_value(v, DataType::Timestamp)?)),
            other => Err(Error::SqlExec(format!(
                "cannot compare TIMESTAMP and {}",
                other.type_name()
            ))),
        };
    }
    if value_data_type(&val) == Some(col_type) {
        Ok(Some(val))
    } else {
        Err(Error::SqlExec(format!(
            "cannot compare {} and {}",
            col_type.name(),
            val.type_name()
        )))
    }
}

/// Coerce a runtime bound value to an index column's `DataType` for range scanning,
/// preserving exact SQL inequality semantics across numeric types.
pub(crate) fn coerce_index_range_bound(
    val: Value,
    inclusive: bool,
    is_lower: bool,
    col_type: DataType,
) -> Result<Option<(Value, bool)>> {
    if matches!(val, Value::Null) {
        return Ok(None);
    }
    if matches!(
        col_type,
        DataType::Int32 | DataType::Int64 | DataType::UInt64 | DataType::Float32 | DataType::Float64
    ) {
        let Some((pivot, order)) = numeric_comparison_pivot(&val, col_type) else {
            return Err(Error::SqlExec(format!(
                "cannot compare {} and {}",
                col_type.name(),
                val.type_name()
            )));
        };
        let eff_inclusive = if is_lower {
            match order {
                Ordering::Less => false,    // pivot < val => strictly > pivot
                Ordering::Greater => true,  // pivot > val => >= pivot
                Ordering::Equal => inclusive,
            }
        } else {
            match order {
                Ordering::Less => true,     // pivot < val => <= pivot
                Ordering::Greater => false, // pivot > val => strictly < pivot
                Ordering::Equal => inclusive,
            }
        };
        return Ok(Some((pivot, eff_inclusive)));
    }
    if col_type == DataType::Timestamp {
        let coerced = match val {
            v @ Value::Timestamp(_) => v,
            v @ Value::VarChar(_) => coerce_value(v, DataType::Timestamp)?,
            other => {
                return Err(Error::SqlExec(format!(
                    "cannot compare TIMESTAMP and {}",
                    other.type_name()
                )));
            }
        };
        return Ok(Some((coerced, inclusive)));
    }
    if value_data_type(&val) == Some(col_type) {
        Ok(Some((val, inclusive)))
    } else {
        Err(Error::SqlExec(format!(
            "cannot compare {} and {}",
            col_type.name(),
            val.type_name()
        )))
    }
}

#[allow(clippy::too_many_arguments)]
pub fn execute_index_nested_loop_join(
    txn: &OwnedTransaction,
    left_rows: Vec<Vec<Value>>,
    kind: JoinKind,
    right_width: usize,
    right_table_id: TableId,
    right_index_id: IndexId,
    key_col_types: &[DataType],
    probe_exprs: &[BoundExpr],
    right_projection: &[usize],
    right_include_row_id: bool,
    right_include_weight: bool,
    right_widen_exprs: &[BoundExpr],
    right_filters: &[BoundExpr],
    residual_on: Option<&BoundExpr>,
    params: &[Value],
) -> Result<Vec<Vec<Value>>> {
    let mut out = Vec::new();
    let mut probe_vals = Vec::with_capacity(probe_exprs.len());
    let mut seen_rids: HashSet<RowId> = HashSet::new();

    for l_row in left_rows {
        probe_vals.clear();
        let mut satisfiable = true;
        for (expr, &col_type) in probe_exprs.iter().zip(key_col_types.iter()) {
            let raw = eval_expr(expr, &l_row, params)?;
            match coerce_index_eq_value(raw, col_type)? {
                Some(v) => probe_vals.push(v),
                None => {
                    satisfiable = false;
                    break;
                }
            }
        }

        let mut matched_any = false;
        if satisfiable
            && let Some((lower, upper)) = encode_scan_bounds(&probe_vals, None, None)
        {
            seen_rids.clear();
            let mut candidate_rids = Vec::new();
            txn.index_scan_range(right_index_id, &lower, upper.as_deref(), |rid| {
                if seen_rids.insert(rid) {
                    candidate_rids.push(rid);
                }
                Ok(true)
            })?;

            for rid in candidate_rids {
                let Some(row) =
                    txn.get_projected(right_table_id, rid, Some(right_projection))?
                else {
                    continue;
                };
                let mut compact = Vec::with_capacity(
                    usize::from(right_include_row_id)
                        + usize::from(right_include_weight)
                        + row.values.len(),
                );
                if right_include_row_id {
                    compact.push(Value::UInt64(row.row_id.0));
                }
                if right_include_weight {
                    compact.push(Value::Int64(row.weight));
                }
                compact.extend(row.values);

                let mut r_row = Vec::with_capacity(right_width);
                for expr in right_widen_exprs {
                    r_row.push(eval_expr(expr, &compact, params)?);
                }

                let mut right_ok = true;
                for rf in right_filters {
                    if !eval_predicate(rf, &r_row, params)? {
                        right_ok = false;
                        break;
                    }
                }
                if !right_ok {
                    continue;
                }

                let mut combined = Vec::with_capacity(l_row.len() + right_width);
                combined.extend_from_slice(&l_row);
                combined.extend(r_row);

                let on_ok = match residual_on {
                    Some(pred) => eval_predicate(pred, &combined, params)?,
                    None => true,
                };
                if on_ok {
                    matched_any = true;
                    out.push(combined);
                }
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
