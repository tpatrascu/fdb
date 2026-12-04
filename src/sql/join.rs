//! Synchronous Hash Join, Nested-Loop Join, and Index Nested-Loop Join operators with
//! SQL NULL-key semantics, null-safe (`IS NOT DISTINCT FROM`) keys, exact numeric join keys,
//! and `Inner | Left | Semi | Anti | Cross | Single | Mark` join kinds.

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
    null_safe: &[bool],
    residual_on: Option<&BoundExpr>,
    params: &[Value],
) -> Result<Vec<Vec<Value>>> {
    let mut hash_table: HashMap<Vec<OrdValue>, Vec<usize>> =
        HashMap::with_capacity(right_rows.len());
    let mut right_families: Vec<Option<KeyFamily>> = vec![None; right_keys.len()];
    let mut mixed_families = false;
    for (r_idx, r_row) in right_rows.iter().enumerate() {
        let mut key = Vec::with_capacity(right_keys.len());
        if evaluate_hash_key(&mut key, right_keys, null_safe, r_row, params)? {
            for (slot, val) in key.iter().enumerate() {
                if let Some(fam) = key_family(&val.0) {
                    match right_families[slot] {
                        None => right_families[slot] = Some(fam),
                        Some(prev) if prev != fam => mixed_families = true,
                        _ => {}
                    }
                }
            }
            hash_table.entry(key).or_default().push(r_idx);
        }
    }

    let mut out = Vec::new();
    let mut probe_key = Vec::with_capacity(left_keys.len());
    let mut scalar_matches = Vec::new();

    for l_row in left_rows {
        let matches: &[usize] =
            if !evaluate_hash_key(&mut probe_key, left_keys, null_safe, &l_row, params)? {
                &[]
            } else if mixed_families || !has_compatible_families(&probe_key, &right_families) {
                scalar_matches.clear();
                for (r_idx, r_row) in right_rows.iter().enumerate() {
                    if keys_match(&probe_key, right_keys, null_safe, r_row, params)? {
                        scalar_matches.push(r_idx);
                    }
                }
                scalar_matches.as_slice()
            } else {
                hash_table.get(&probe_key).map_or(&[], Vec::as_slice)
            };

        emit_join_matches(
            &mut out,
            l_row,
            &right_rows,
            matches,
            kind,
            right_width,
            residual_on,
            params,
        )?;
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
    let all_right: Vec<usize> = (0..right_rows.len()).collect();
    for l_row in left_rows {
        emit_join_matches(
            &mut out,
            l_row,
            &right_rows,
            &all_right,
            kind,
            right_width,
            on,
            params,
        )?;
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn emit_join_matches(
    out: &mut Vec<Vec<Value>>,
    l_row: Vec<Value>,
    right_rows: &[Vec<Value>],
    candidates: &[usize],
    kind: JoinKind,
    right_width: usize,
    residual_on: Option<&BoundExpr>,
    params: &[Value],
) -> Result<()> {
    match kind {
        JoinKind::Inner | JoinKind::Cross => {
            for &r_idx in candidates {
                let mut combined = Vec::with_capacity(l_row.len() + right_width);
                combined.extend_from_slice(&l_row);
                combined.extend_from_slice(&right_rows[r_idx]);
                let ok = match residual_on {
                    Some(pred) => eval_predicate(pred, &combined, params)?,
                    None => true,
                };
                if ok {
                    out.push(combined);
                }
            }
        }
        JoinKind::Left => {
            let mut matched_any = false;
            for &r_idx in candidates {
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
            if !matched_any {
                let mut combined = Vec::with_capacity(l_row.len() + right_width);
                combined.extend(l_row);
                combined.resize(combined.len() + right_width, Value::Null);
                out.push(combined);
            }
        }
        JoinKind::Semi => {
            for &r_idx in candidates {
                let ok = match residual_on {
                    Some(pred) => {
                        let mut combined = Vec::with_capacity(l_row.len() + right_width);
                        combined.extend_from_slice(&l_row);
                        combined.extend_from_slice(&right_rows[r_idx]);
                        eval_predicate(pred, &combined, params)?
                    }
                    None => true,
                };
                if ok {
                    out.push(l_row);
                    break;
                }
            }
        }
        JoinKind::Anti => {
            let mut matched = false;
            for &r_idx in candidates {
                let ok = match residual_on {
                    Some(pred) => {
                        let mut combined = Vec::with_capacity(l_row.len() + right_width);
                        combined.extend_from_slice(&l_row);
                        combined.extend_from_slice(&right_rows[r_idx]);
                        eval_predicate(pred, &combined, params)?
                    }
                    None => true,
                };
                if ok {
                    matched = true;
                    break;
                }
            }
            if !matched {
                out.push(l_row);
            }
        }
        JoinKind::Single => {
            let mut matched_row: Option<Vec<Value>> = None;
            for &r_idx in candidates {
                let mut combined = Vec::with_capacity(l_row.len() + right_width);
                combined.extend_from_slice(&l_row);
                combined.extend_from_slice(&right_rows[r_idx]);
                let ok = match residual_on {
                    Some(pred) => eval_predicate(pred, &combined, params)?,
                    None => true,
                };
                if ok {
                    if matched_row.is_some() {
                        return Err(Error::SqlExec(
                            "scalar subquery produced more than one row".into(),
                        ));
                    }
                    matched_row = Some(combined);
                }
            }
            match matched_row {
                Some(row) => out.push(row),
                None => {
                    let mut combined = Vec::with_capacity(l_row.len() + right_width);
                    combined.extend(l_row);
                    combined.resize(combined.len() + right_width, Value::Null);
                    out.push(combined);
                }
            }
        }
        JoinKind::Mark { is_in: false } => {
            let mut matched = false;
            for &r_idx in candidates {
                let ok = match residual_on {
                    Some(pred) => {
                        let mut combined = Vec::with_capacity(l_row.len() + right_width);
                        combined.extend_from_slice(&l_row);
                        combined.extend_from_slice(&right_rows[r_idx]);
                        eval_predicate(pred, &combined, params)?
                    }
                    None => true,
                };
                if ok {
                    matched = true;
                    break;
                }
            }
            let mut row = l_row;
            row.push(Value::Bool(matched));
            out.push(row);
        }
        JoinKind::Mark { is_in: true } => {
            // 3-valued IN semantics over right rows matching `eq_keys`:
            // - empty candidate set => FALSE (even if lhs is NULL)
            // - any TRUE => TRUE
            // - else any NULL => NULL
            // - else => FALSE
            let mut matched_true = false;
            let mut matched_null = false;
            for &r_idx in candidates {
                let val = match residual_on {
                    Some(pred) => {
                        let mut combined = Vec::with_capacity(l_row.len() + right_width);
                        combined.extend_from_slice(&l_row);
                        combined.extend_from_slice(&right_rows[r_idx]);
                        eval_expr(pred, &combined, params)?
                    }
                    None => Value::Bool(true),
                };
                match val {
                    Value::Bool(true) => {
                        matched_true = true;
                        break;
                    }
                    Value::Null => matched_null = true,
                    Value::Bool(false) => {}
                    other => {
                        return Err(Error::SqlExec(format!(
                            "expected boolean IN comparison, got {}",
                            other.type_name()
                        )));
                    }
                }
            }
            let mark = if matched_true {
                Value::Bool(true)
            } else if matched_null {
                Value::Null
            } else {
                Value::Bool(false)
            };
            let mut row = l_row;
            row.push(mark);
            out.push(row);
        }
    }
    Ok(())
}

/// Coerce a runtime value to an index column's exact `DataType` for equality probing.
/// Returns `Ok(None)` if `val` is `NULL` or mathematically impossible to equal any value of `col_type`.
pub(crate) fn coerce_index_eq_value(val: Value, col_type: DataType) -> Result<Option<Value>> {
    if matches!(val, Value::Null) {
        return Ok(None);
    }
    if matches!(
        col_type,
        DataType::Int32
            | DataType::Int64
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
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
        DataType::Int32
            | DataType::Int64
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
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
                Ordering::Less => false,
                Ordering::Greater => true,
                Ordering::Equal => inclusive,
            }
        } else {
            match order {
                Ordering::Less => true,
                Ordering::Greater => false,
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
        if satisfiable && let Some((lower, upper)) = encode_scan_bounds(&probe_vals, None, None) {
            seen_rids.clear();
            let mut candidate_rids = Vec::new();
            txn.index_scan_range(right_index_id, &lower, upper.as_deref(), |rid| {
                if seen_rids.insert(rid) {
                    candidate_rids.push(rid);
                }
                Ok(true)
            })?;

            for rid in candidate_rids {
                let Some(row) = txn.get_projected(right_table_id, rid, Some(right_projection))?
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
                    match kind {
                        JoinKind::Semi => {
                            out.push(l_row.clone());
                            break;
                        }
                        JoinKind::Anti => break,
                        _ => out.push(combined),
                    }
                }
            }
        }

        if !matched_any {
            match kind {
                JoinKind::Left => {
                    let mut combined = Vec::with_capacity(l_row.len() + right_width);
                    combined.extend(l_row);
                    combined.resize(combined.len() + right_width, Value::Null);
                    out.push(combined);
                }
                JoinKind::Anti => out.push(l_row),
                _ => {}
            }
        }
    }

    Ok(out)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum KeyFamily {
    Numeric,
    Other(DataType),
}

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

fn has_compatible_families(key: &[OrdValue], expected: &[Option<KeyFamily>]) -> bool {
    key.iter()
        .zip(expected)
        .all(|(value, exp)| match (key_family(&value.0), exp) {
            (Some(f), Some(e)) => f == *e,
            _ => true,
        })
}

fn evaluate_hash_key(
    key: &mut Vec<OrdValue>,
    expressions: &[BoundExpr],
    null_safe: &[bool],
    row: &[Value],
    params: &[Value],
) -> Result<bool> {
    key.clear();
    for (i, expr) in expressions.iter().enumerate() {
        let value = eval_expr(expr, row, params)?;
        if matches!(value, Value::Null) {
            if null_safe.get(i).copied().unwrap_or(false) {
                key.push(OrdValue(Value::Null));
                continue;
            }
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
    null_safe: &[bool],
    right_row: &[Value],
    params: &[Value],
) -> Result<bool> {
    for (i, (left_key, right_expr)) in probe_key.iter().zip(right_keys).enumerate() {
        let right_key = eval_expr(right_expr, right_row, params)?;
        let ns = null_safe.get(i).copied().unwrap_or(false);
        match (&left_key.0, &right_key) {
            (Value::Null, Value::Null) if ns => continue,
            (Value::Null, _) | (_, Value::Null) => return Ok(false),
            (l, r) => {
                if sql_compare(l, r)? != Some(Ordering::Equal) {
                    return Ok(false);
                }
            }
        }
    }
    Ok(true)
}
