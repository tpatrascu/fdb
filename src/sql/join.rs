//! Synchronous Hash Join and Nested-Loop Join operators with SQL NULL-key semantics
//! and numeric join-key promotion.

use std::collections::HashMap;

use crate::error::Result;
use crate::sql::binder::JoinKind;
use crate::sql::expr::{BoundExpr, eval_expr, eval_predicate};
use crate::sql::types::{coerce_value, promote_numeric_type, value_data_type};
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
    // Determine common key types when left & right key types differ (e.g. INT64 = UINT64).
    let key_targets: Vec<Option<DataType>> = left_keys
        .iter()
        .zip(right_keys.iter())
        .map(|(lk, rk)| match (lk.inferred_type(), rk.inferred_type()) {
            (Some(a), Some(b)) if a != b => promote_numeric_type(a, b),
            (Some(a), Some(_)) => Some(a),
            _ => None,
        })
        .collect();

    // Build hash table over right side (skip rows with any NULL key since NULL != NULL).
    let mut hash_table: HashMap<Vec<OrdValue>, Vec<usize>> =
        HashMap::with_capacity(right_rows.len());
    for (r_idx, r_row) in right_rows.iter().enumerate() {
        let mut key = Vec::with_capacity(right_keys.len());
        let mut has_null = false;
        for (k_expr, target_ty) in right_keys.iter().zip(&key_targets) {
            let v = eval_expr(k_expr, r_row, params)?;
            if matches!(v, Value::Null) {
                has_null = true;
                break;
            }
            let normalized = normalize_join_key(v, *target_ty)?;
            key.push(OrdValue(normalized));
        }
        if !has_null {
            hash_table.entry(key).or_default().push(r_idx);
        }
    }

    let mut out = Vec::new();
    let mut probe_key = Vec::with_capacity(left_keys.len());

    for l_row in left_rows {
        probe_key.clear();
        let mut has_null = false;
        for (k_expr, target_ty) in left_keys.iter().zip(&key_targets) {
            let v = eval_expr(k_expr, &l_row, params)?;
            if matches!(v, Value::Null) {
                has_null = true;
                break;
            }
            let normalized = normalize_join_key(v, *target_ty)?;
            probe_key.push(OrdValue(normalized));
        }

        let mut matched_any = false;
        if !has_null && let Some(matches) = hash_table.get(&probe_key) {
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

fn normalize_join_key(v: Value, target_ty: Option<DataType>) -> Result<Value> {
    match target_ty {
        Some(t) if value_data_type(&v) != Some(t) => coerce_value(v, t),
        _ => Ok(v),
    }
}
