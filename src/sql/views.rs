//! Bridge between SQL `CREATE MATERIALIZED VIEW` / `SELECT FROM <mv>` and `fdb`'s
//! native DBSP incremental materialized views (`DistinctView`, `GroupByView`, `JoinView`).

use crate::db::Database;
use crate::dbsp::operator::{AggSpec, AggValue};
use crate::dbsp::view::{JoinKeyTransform, RegisteredView};
use crate::error::{Error, Result};
use crate::sql::binder::{
    AggKind, BoundFrom, BoundQuery, BoundSelect, BoundSetExpr, BoundSource, HirExpr, JoinKind,
};
use crate::sql::expr::{BinaryOp, BoundExpr, split_conjuncts, try_to_view_predicate};
use crate::sql::types::{ColumnMeta, SqlNumber, coerce_value, promote_numeric_type};
use crate::types::{DataType, OrdValue, TableId, Value};

/// Inspect the SQL output columns of any registered DBSP materialized view.
pub fn view_columns(db: &Database, view: &RegisteredView) -> Result<Vec<ColumnMeta>> {
    let mut cols = match view {
        RegisteredView::Distinct(v) => {
            let schema = db.table_schema(v.table_id)?;
            match v.bound_projection() {
                Some(proj) => proj
                    .iter()
                    .map(|&idx| {
                        let c = &schema.columns[idx];
                        ColumnMeta::new(&c.name, c.data_type, c.nullable)
                    })
                    .collect(),
                None => schema
                    .columns
                    .iter()
                    .map(|c| ColumnMeta::new(&c.name, c.data_type, c.nullable))
                    .collect(),
            }
        }
        RegisteredView::GroupBy(v) => {
            let schema = db.table_schema(v.table_id)?;
            let mut out = Vec::with_capacity(v.group_cols.len() + v.specs.len());
            for &idx in &v.group_cols {
                let c = &schema.columns[idx];
                out.push(ColumnMeta::new(&c.name, c.data_type, c.nullable));
            }
            for spec in &v.specs {
                match *spec {
                    AggSpec::Count => out.push(ColumnMeta::new("count", DataType::Int64, false)),
                    AggSpec::CountNonNull { col } => out.push(ColumnMeta::new(
                        format!("count_{}", schema.columns[col].name),
                        DataType::Int64,
                        false,
                    )),
                    AggSpec::SumI64 { col } => out.push(ColumnMeta::new(
                        format!("sum_{}", schema.columns[col].name),
                        DataType::Int64,
                        true,
                    )),
                    AggSpec::SumF64 { col } => out.push(ColumnMeta::new(
                        format!("sum_{}", schema.columns[col].name),
                        DataType::Float64,
                        true,
                    )),
                    AggSpec::AvgF64 { col } => out.push(ColumnMeta::new(
                        format!("avg_{}", schema.columns[col].name),
                        DataType::Float64,
                        true,
                    )),
                    AggSpec::Min { col } => out.push(ColumnMeta::new(
                        format!("min_{}", schema.columns[col].name),
                        schema.columns[col].data_type,
                        true,
                    )),
                    AggSpec::Max { col } => out.push(ColumnMeta::new(
                        format!("max_{}", schema.columns[col].name),
                        schema.columns[col].data_type,
                        true,
                    )),
                }
            }
            out
        }
        RegisteredView::Join(v) => {
            let left = db.table_schema(v.left_table_id)?;
            let right = db.table_schema(v.right_table_id)?;
            let [left_count, right_count] = v.source_projections.as_ref().map_or(
                [left.columns.len(), right.columns.len()],
                |[left, right]| [left.len(), right.len()],
            );
            let mut out = Vec::with_capacity(left_count + right_count);
            for c in left.columns.iter().take(left_count) {
                out.push(ColumnMeta::new(&c.name, c.data_type, c.nullable));
            }
            for c in right.columns.iter().take(right_count) {
                let name = if out.iter().any(|existing| existing.name == c.name) {
                    format!("{}_{}", right.name, c.name)
                } else {
                    c.name.clone()
                };
                out.push(ColumnMeta::new(name, c.data_type, c.nullable));
            }
            out
        }
    };

    if let Some(names) = view.sql_column_names()
        && names.len() == cols.len()
    {
        for (col, alias) in cols.iter_mut().zip(names) {
            col.name.clone_from(alias);
        }
    }
    Ok(cols)
}

/// Materialize the current rows of a live DBSP view into SQL rows.
pub fn materialize_view_rows(view: &RegisteredView) -> Vec<Vec<Value>> {
    match view {
        RegisteredView::Distinct(v) => {
            let snap = v.snapshot();
            let mut rows = Vec::new();
            for (tuple, weight) in snap.iter() {
                if weight > 0 {
                    rows.push(tuple.iter().map(|ov| ov.0.clone()).collect());
                }
            }
            rows
        }
        RegisteredView::GroupBy(v) => {
            let snap = v.snapshot();
            let mut rows = Vec::with_capacity(snap.len());
            for (group_key, aggs) in snap {
                let mut row = Vec::with_capacity(group_key.len() + aggs.len());
                for ov in group_key {
                    row.push(ov.0);
                }
                for agg in aggs {
                    let val = match agg {
                        AggValue::Count(n) => Value::Int64(n),
                        AggValue::SumI64(s) => Value::Int64(s),
                        AggValue::SumF64(s) => s.0,
                        AggValue::AvgF64(a) => a.map_or(Value::Null, |ov| ov.0),
                        AggValue::Min(m) => m.map_or(Value::Null, |ov| ov.0),
                        AggValue::Max(m) => m.map_or(Value::Null, |ov| ov.0),
                    };
                    row.push(val);
                }
                rows.push(row);
            }
            rows
        }
        RegisteredView::Join(v) => {
            let snap = v.snapshot();
            let mut rows = Vec::new();
            for ((_key, left_tuple, right_tuple), weight) in snap.iter() {
                if weight <= 0 {
                    continue;
                }
                let mut row = Vec::with_capacity(left_tuple.len() + right_tuple.len());
                for ov in left_tuple {
                    row.push(ov.0.clone());
                }
                for ov in right_tuple {
                    row.push(ov.0.clone());
                }
                for _ in 0..weight {
                    rows.push(row.clone());
                }
            }
            rows
        }
    }
}

/// Compile a bound SQL `CREATE MATERIALIZED VIEW <name> AS <query>` into one of `fdb`'s
/// native incremental DBSP views (`DistinctView`, `GroupByView`, or `JoinView`).
pub fn create_dbsp_materialized_view(
    db: &Database,
    name: &str,
    query: &BoundQuery,
    if_not_exists: bool,
) -> Result<()> {
    if db.table_exists(name) {
        return Err(Error::SqlPlan(format!(
            "cannot create materialized view '{name}': a table with that name already exists"
        )));
    }
    if db.get_view(name).is_some() {
        if if_not_exists {
            return Ok(());
        }
        return Err(Error::SqlPlan(format!(
            "materialized view '{name}' already exists"
        )));
    }

    if !query.ctes.is_empty()
        || !query.order_by.is_empty()
        || query.limit.is_some()
        || query.offset.is_some()
    {
        return Err(Error::SqlPlan(
            "CREATE MATERIALIZED VIEW does not support WITH, ORDER BY, LIMIT, or OFFSET".into(),
        ));
    }

    let BoundSetExpr::Select(sel) = &query.body else {
        return Err(Error::SqlPlan(
            "CREATE MATERIALIZED VIEW currently requires a single SELECT query".into(),
        ));
    };

    if sel.having.is_some() {
        return Err(Error::SqlPlan(
            "CREATE MATERIALIZED VIEW does not support HAVING".into(),
        ));
    }

    let from = sel
        .from
        .as_ref()
        .ok_or_else(|| Error::SqlPlan("CREATE MATERIALIZED VIEW requires a FROM clause".into()))?;

    // Case 1: Two-table Inner Equi-Join -> JoinView
    if !from.joins.is_empty() {
        return register_join_mv(db, name, from, sel);
    }

    // Single base table required for DistinctView and GroupByView
    let table_id = match &from.base.source {
        BoundSource::Table(tid) => *tid,
        BoundSource::View { .. } => {
            let vn = &from.base.name;
            return Err(Error::SqlPlan(format!(
                "CREATE MATERIALIZED VIEW over another view '{vn}' is not yet supported"
            )));
        }
        BoundSource::Cte(_) | BoundSource::Derived(_) => {
            return Err(Error::SqlPlan(
                "CREATE MATERIALIZED VIEW requires a base table source".into(),
            ));
        }
    };
    let schema = db.table_schema(table_id)?;
    let n_user_cols = schema.columns.len();

    // Translate optional WHERE predicate to pushable ColumnPredicate
    let predicate = if let Some(ref hir_filter) = sel.filter {
        let filter = hir_filter.to_bound_expr()?;
        let remapped_ok = {
            let mut refs = std::collections::BTreeSet::new();
            filter.collect_col_refs(&mut refs);
            refs.iter().all(|&i| i < n_user_cols)
        };
        if !remapped_ok {
            return Err(Error::SqlPlan(
                "CREATE MATERIALIZED VIEW WHERE clause cannot reference system columns".into(),
            ));
        }
        let pred = try_to_view_predicate(&filter, &schema).ok_or_else(|| {
            Error::SqlPlan(
                "CREATE MATERIALIZED VIEW WHERE clause must use simple column comparisons (=, !=, <, <=, >, >=, IS [NOT] NULL, AND, OR)".into(),
            )
        })?;
        Some(pred)
    } else {
        None
    };

    // Case 2: Group-By / Aggregation -> GroupByView
    if sel.is_grouped() {
        let mut group_cols = Vec::with_capacity(sel.group_by.len());
        for g in &sel.group_by {
            match g {
                HirExpr::ColumnRef {
                    depth: 0, index, ..
                } if *index < n_user_cols => {
                    group_cols.push(*index);
                }
                _ => {
                    return Err(Error::SqlPlan(
                        "CREATE MATERIALIZED VIEW GROUP BY items must be plain base-table columns"
                            .into(),
                    ));
                }
            }
        }

        let mut specs = Vec::new();
        let mut col_names = Vec::new();
        let mut expected_group_pos = 0usize;

        for (expr, col_meta) in sel.select_exprs.iter().zip(sel.output_columns.iter()) {
            match expr {
                HirExpr::ColumnRef {
                    depth: 0, index, ..
                } if *index < group_cols.len() => {
                    if *index != expected_group_pos {
                        return Err(Error::SqlPlan(
                            "CREATE MATERIALIZED VIEW SELECT must list GROUP BY columns first in order, followed by aggregates".into(),
                        ));
                    }
                    expected_group_pos += 1;
                    col_names.push(col_meta.name.clone());
                }
                HirExpr::ColumnRef {
                    depth: 0, index, ..
                } if *index >= group_cols.len() => {
                    if expected_group_pos < group_cols.len() {
                        return Err(Error::SqlPlan(
                            "CREATE MATERIALIZED VIEW SELECT must list all GROUP BY columns before aggregate functions".into(),
                        ));
                    }
                    let agg = &sel.aggregates[*index - group_cols.len()];
                    if agg.distinct {
                        return Err(Error::SqlPlan(
                            "CREATE MATERIALIZED VIEW does not support DISTINCT inside aggregate functions".into(),
                        ));
                    }
                    let spec = match agg.kind {
                        AggKind::CountStar => AggSpec::Count,
                        AggKind::Count => AggSpec::CountNonNull {
                            col: extract_plain_col_hir(agg.arg.as_ref(), n_user_cols)?,
                        },
                        AggKind::Sum => {
                            let col = extract_plain_col_hir(agg.arg.as_ref(), n_user_cols)?;
                            match schema.columns[col].data_type {
                                DataType::Int64 | DataType::Int32 => AggSpec::SumI64 { col },
                                DataType::Float64 | DataType::Float32 => AggSpec::SumF64 { col },
                                other => {
                                    return Err(Error::SqlPlan(format!(
                                        "SUM in materialized view unsupported for type {}",
                                        other.name()
                                    )));
                                }
                            }
                        }
                        AggKind::Avg => {
                            let col = extract_plain_col_hir(agg.arg.as_ref(), n_user_cols)?;
                            AggSpec::AvgF64 { col }
                        }
                        AggKind::Min => {
                            let col = extract_plain_col_hir(agg.arg.as_ref(), n_user_cols)?;
                            AggSpec::Min { col }
                        }
                        AggKind::Max => {
                            let col = extract_plain_col_hir(agg.arg.as_ref(), n_user_cols)?;
                            AggSpec::Max { col }
                        }
                    };
                    specs.push(spec);
                    col_names.push(col_meta.name.clone());
                }
                _ => {
                    return Err(Error::SqlPlan(
                        "CREATE MATERIALIZED VIEW with GROUP BY only supports plain group columns and COUNT/SUM/AVG/MIN/MAX".into(),
                    ));
                }
            }
        }
        if expected_group_pos != group_cols.len() {
            return Err(Error::SqlPlan(
                "CREATE MATERIALIZED VIEW SELECT must include every GROUP BY column".into(),
            ));
        }

        db.register_group_by_view_with_names(
            name,
            table_id,
            predicate,
            group_cols,
            specs,
            Some(col_names),
        )?;
        return Ok(());
    }

    // Case 3: SELECT DISTINCT ... -> DistinctView
    if sel.distinct {
        let mut proj = Vec::with_capacity(sel.output_columns.len());
        let mut col_names = Vec::with_capacity(sel.output_columns.len());
        for (expr, col_meta) in sel.select_exprs.iter().zip(sel.output_columns.iter()) {
            match expr {
                HirExpr::ColumnRef {
                    depth: 0, index, ..
                } if *index < n_user_cols => {
                    proj.push(*index);
                    col_names.push(col_meta.name.clone());
                }
                _ => {
                    return Err(Error::SqlPlan(
                        "CREATE MATERIALIZED VIEW SELECT DISTINCT only supports plain base-table columns".into(),
                    ));
                }
            }
        }
        let projection =
            if proj.len() == n_user_cols && proj.iter().enumerate().all(|(i, &c)| i == c) {
                None
            } else {
                Some(proj)
            };
        db.register_distinct_view_with_names(
            name,
            table_id,
            predicate,
            projection,
            Some(col_names),
        )?;
        return Ok(());
    }

    Err(Error::SqlPlan(
        "CREATE MATERIALIZED VIEW supports: (1) SELECT DISTINCT ..., (2) SELECT <group_cols>, <agg> GROUP BY ..., or (3) SELECT * FROM t1 JOIN t2 ON t1.k = t2.k".into(),
    ))
}

fn extract_plain_col_hir(arg: Option<&HirExpr>, n_user_cols: usize) -> Result<usize> {
    match arg {
        Some(HirExpr::ColumnRef {
            depth: 0, index, ..
        }) if *index < n_user_cols => Ok(*index),
        _ => Err(Error::SqlPlan(
            "aggregate argument in CREATE MATERIALIZED VIEW must be a plain base-table column"
                .into(),
        )),
    }
}

fn register_join_mv(db: &Database, name: &str, from: &BoundFrom, sel: &BoundSelect) -> Result<()> {
    if from.joins.len() != 1 || sel.filter.is_some() || sel.is_grouped() || sel.distinct {
        return Err(Error::SqlPlan(
            "CREATE MATERIALIZED VIEW join supports a single INNER JOIN between two base tables without WHERE/GROUP BY/DISTINCT".into(),
        ));
    }
    let join = &from.joins[0];
    if join.kind != JoinKind::Inner {
        return Err(Error::SqlPlan(
            "CREATE MATERIALIZED VIEW join only supports INNER JOIN".into(),
        ));
    }
    let left_tid = match from.base.source {
        BoundSource::Table(tid) => tid,
        _ => {
            return Err(Error::SqlPlan(
                "CREATE MATERIALIZED VIEW join requires base tables".into(),
            ));
        }
    };
    let right_tid: TableId = match join.right.source {
        BoundSource::Table(tid) => tid,
        _ => {
            return Err(Error::SqlPlan(
                "CREATE MATERIALIZED VIEW join requires base tables".into(),
            ));
        }
    };
    let left_schema = db.table_schema(left_tid)?;
    let right_schema = db.table_schema(right_tid)?;
    let left_width = from.base.width;

    let on_hir = join.on.as_ref().ok_or_else(|| {
        Error::SqlPlan("CREATE MATERIALIZED VIEW join requires an ON t1.col = t2.col clause".into())
    })?;
    let on_expr = on_hir.to_bound_expr()?;
    let conjuncts = split_conjuncts(&on_expr);
    if conjuncts.len() != 1 {
        return Err(Error::SqlPlan(
            "CREATE MATERIALIZED VIEW join requires a single equi-join key predicate (t1.k = t2.k)"
                .into(),
        ));
    }
    let (left_key, right_key) = match &conjuncts[0] {
        BoundExpr::Binary {
            left,
            op: BinaryOp::Eq,
            right,
        } => match (left.as_ref(), right.as_ref()) {
            (BoundExpr::ColumnRef { index: a, .. }, BoundExpr::ColumnRef { index: b, .. }) => {
                if *a < left_schema.columns.len() && *b >= left_width {
                    let rk = *b - left_width;
                    if rk < right_schema.columns.len() {
                        (*a, rk)
                    } else {
                        return Err(Error::SqlPlan("join key cannot be a system column".into()));
                    }
                } else if *b < left_schema.columns.len() && *a >= left_width {
                    let rk = *a - left_width;
                    if rk < right_schema.columns.len() {
                        (*b, rk)
                    } else {
                        return Err(Error::SqlPlan("join key cannot be a system column".into()));
                    }
                } else {
                    return Err(Error::SqlPlan(
                        "join ON clause must compare one column from the left table with one column from the right table".into(),
                    ));
                }
            }
            _ => {
                return Err(Error::SqlPlan(
                    "CREATE MATERIALIZED VIEW join ON clause must be col_a = col_b".into(),
                ));
            }
        },
        _ => {
            return Err(Error::SqlPlan(
                "CREATE MATERIALIZED VIEW join ON clause must be an equality comparison".into(),
            ));
        }
    };

    // The incremental join returns all columns in source order.
    let expected_len = left_schema.columns.len() + right_schema.columns.len();
    let matches_default = sel.output_columns.len() == expected_len
        && sel
            .select_exprs
            .iter()
            .take(expected_len)
            .enumerate()
            .all(|(pos, expr)| {
                let expected_idx = if pos < left_schema.columns.len() {
                    pos
                } else {
                    left_width + (pos - left_schema.columns.len())
                };
                matches!(
                    expr,
                    HirExpr::ColumnRef { depth: 0, index, .. } if *index == expected_idx
                )
            });
    if !matches_default {
        return Err(Error::SqlPlan(
            "CREATE MATERIALIZED VIEW join must select all source columns in order".into(),
        ));
    }
    let aliases = sel.output_columns.iter().map(|c| c.name.clone()).collect();
    let left_type = left_schema.columns[left_key].data_type;
    let right_type = right_schema.columns[right_key].data_type;
    let key: JoinKeyTransform = match (left_type, right_type) {
        (left, right) if left == right || promote_numeric_type(left, right).is_some() => {
            sql_join_key
        }
        (DataType::Timestamp, DataType::VarChar) | (DataType::VarChar, DataType::Timestamp) => {
            sql_timestamp_join_key
        }
        _ => {
            return Err(Error::SqlPlan(format!(
                "cannot join {} and {} in a materialized view",
                left_type.name(),
                right_type.name()
            )));
        }
    };
    db.register_join_view_with_names(
        name,
        (left_tid, left_key),
        (right_tid, right_key),
        Some(aliases),
        Some(key),
    )?;
    Ok(())
}

fn sql_join_key(OrdValue(value): OrdValue) -> Result<Option<OrdValue>> {
    if matches!(value, Value::Null) {
        return Ok(None);
    }
    let key = SqlNumber::from_value(&value).map_or(value, SqlNumber::canonical_value);
    Ok(Some(OrdValue(key)))
}

fn sql_timestamp_join_key(OrdValue(value): OrdValue) -> Result<Option<OrdValue>> {
    if matches!(value, Value::Null) {
        return Ok(None);
    }
    coerce_value(value, DataType::Timestamp)
        .map(OrdValue)
        .map(Some)
}
