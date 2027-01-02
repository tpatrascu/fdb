//! Table-valued function execution operators (`generate_series` and `unnest [WITH ORDINALITY]`).
//!
//! - [`TableFuncSource`]: standalone [`PipelineSource`] for uncorrelated table functions
//!   (`FROM generate_series(1, 100)`, `FROM unnest(ARRAY[...])`), emitting chunked batches
//!   while polling [`ExecContext::check_cancelled`].
//! - [`TableFuncOp`]: streaming [`VectorizedOp`] (`can_amplify() == true`) for correlated /
//!   `LATERAL` table functions (`FROM p, unnest(p.path) WITH ORDINALITY`, `CROSS JOIN LATERAL
//!   generate_series(1, t.n)`), using Arrow `take` directly on input columns and `ListArray`
//!   child buffers without per-row `Value` allocation.

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Int32Array, Int64Array, ListArray, RecordBatch, TimestampMicrosecondArray,
    UInt32Array, UInt64Array,
};
use arrow_schema::SchemaRef;
use arrow_select::take;

use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, has_long_columns, row_long_bytes, values_to_arrow_array};
use crate::exec::pipeline::{ExecContext, PipelineSource, VectorizedOp};
use crate::exec::stop;
use crate::exec::vec_expr::VecExpr;
use crate::sql::binder::TableFuncKind;
use crate::sql::expr::{BoundExpr, eval_expr};
use crate::sql::types::coerce_value;
use crate::types::{DataType, Value};

fn value_to_series_i128(v: &Value, elem_type: DataType, is_step: bool) -> Result<Option<i128>> {
    if matches!(v, Value::Null) {
        return Ok(None);
    }
    if elem_type == DataType::Timestamp {
        if is_step {
            return match v {
                Value::Int64(us) => Ok(Some(i128::from(*us))),
                Value::Int32(us) => Ok(Some(i128::from(*us))),
                other => Err(Error::SqlExec(format!(
                    "generate_series timestamp step expects INTERVAL, got {}",
                    other.type_name()
                ))),
            };
        }
        let coerced = coerce_value(v.clone(), DataType::Timestamp)?;
        return match coerced {
            Value::Null => Ok(None),
            Value::Timestamp(us) => Ok(Some(i128::from(us))),
            _ => unreachable!(),
        };
    }

    let raw = match v {
        Value::Int32(x) => i128::from(*x),
        Value::Int64(x) => i128::from(*x),
        Value::UInt64(x) => i128::from(*x),
        other => {
            return Err(Error::SqlExec(format!(
                "generate_series expects integer argument, got {}",
                other.type_name()
            )));
        }
    };
    if !is_step {
        match elem_type {
            DataType::Int32 if i32::try_from(raw).is_err() => {
                return Err(Error::SqlExec(format!(
                    "generate_series bound {raw} out of range for INT32"
                )));
            }
            DataType::Int64 if i64::try_from(raw).is_err() => {
                return Err(Error::SqlExec(format!(
                    "generate_series bound {raw} out of range for INT64"
                )));
            }
            DataType::UInt64 if u64::try_from(raw).is_err() => {
                return Err(Error::SqlExec(format!(
                    "generate_series bound {raw} out of range for UINT64"
                )));
            }
            _ => {}
        }
    }
    Ok(Some(raw))
}

fn build_series_array(elem_type: DataType, vals: &[i128]) -> Result<ArrayRef> {
    match elem_type {
        DataType::Int32 => {
            let mut out = Vec::with_capacity(vals.len());
            for &v in vals {
                out.push(i32::try_from(v).map_err(|_| {
                    Error::SqlExec(format!("generate_series value {v} out of range for INT32"))
                })?);
            }
            Ok(Arc::new(Int32Array::from(out)))
        }
        DataType::Int64 => {
            let mut out = Vec::with_capacity(vals.len());
            for &v in vals {
                out.push(i64::try_from(v).map_err(|_| {
                    Error::SqlExec(format!("generate_series value {v} out of range for INT64"))
                })?);
            }
            Ok(Arc::new(Int64Array::from(out)))
        }
        DataType::UInt64 => {
            let mut out = Vec::with_capacity(vals.len());
            for &v in vals {
                out.push(u64::try_from(v).map_err(|_| {
                    Error::SqlExec(format!("generate_series value {v} out of range for UINT64"))
                })?);
            }
            Ok(Arc::new(UInt64Array::from(out)))
        }
        DataType::Timestamp => {
            let mut out = Vec::with_capacity(vals.len());
            for &v in vals {
                out.push(i64::try_from(v).map_err(|_| {
                    Error::SqlExec(format!(
                        "generate_series timestamp {v} out of range for TIMESTAMP"
                    ))
                })?);
            }
            Ok(Arc::new(TimestampMicrosecondArray::from(out)))
        }
        other => Err(Error::SqlExec(format!(
            "unsupported generate_series element type {}",
            other.name()
        ))),
    }
}

#[inline]
fn series_has_more(cur: i128, stop: i128, step: i128) -> bool {
    if step > 0 { cur <= stop } else { cur >= stop }
}

/// Start, end and step of a series without an input. `None` if it has no rows.
fn series_range(
    args: &[BoundExpr],
    elem_type: DataType,
    params: &[Value],
) -> Result<Option<(i128, i128, i128)>> {
    let start_v = eval_expr(&args[0], &[], params)?;
    let stop_v = eval_expr(&args[1], &[], params)?;
    let step_v = match args.get(2) {
        Some(step) => Some(eval_expr(step, &[], params)?),
        None => None,
    };
    let Some(start) = value_to_series_i128(&start_v, elem_type, false)? else {
        return Ok(None);
    };
    let Some(stop) = value_to_series_i128(&stop_v, elem_type, false)? else {
        return Ok(None);
    };
    let step = match step_v {
        Some(sv) => match value_to_series_i128(&sv, elem_type, true)? {
            Some(s) => s,
            None => return Ok(None),
        },
        None => 1i128,
    };
    if step == 0 {
        return Err(Error::SqlExec("generate_series step cannot be zero".into()));
    }
    Ok(series_has_more(start, stop, step).then_some((start, stop, step)))
}

/// The rows of a table function for each row of its input, for the planner (ST-16). The arguments
/// must not need more than `params`. `None` if they have an error, which the execution then reports.
#[doc(hidden)]
pub fn known_rows(kind: TableFuncKind, args: &[BoundExpr], params: &[Value]) -> Option<f64> {
    let length = |list: &Value| match list {
        Value::Null => Some(0),
        Value::List { values, .. } => Some(values.len()),
        _ => None,
    };
    match kind {
        TableFuncKind::GenerateSeries { elem_type, .. } => {
            let range = series_range(args, elem_type, params).ok()?;
            Some(range.map_or(0.0, |(start, stop, step)| {
                ((stop - start) / step + 1) as f64
            }))
        }
        TableFuncKind::Unnest { .. } => {
            let mut longest = 0;
            for arg in args {
                // Long arrays are not copied.
                let rows = match arg {
                    BoundExpr::Literal(list) => length(list),
                    BoundExpr::Param { index } => length(params.get(*index)?),
                    _ => length(&eval_expr(arg, &[], params).ok()?),
                };
                longest = longest.max(rows?);
            }
            Some(longest as f64)
        }
    }
}

/// Standalone [`PipelineSource`] for uncorrelated `generate_series` / `unnest`.
pub struct TableFuncSource {
    kind: TableFuncKind,
    args: Vec<BoundExpr>,
    func_output_types: Vec<DataType>,
    output_schema: SchemaRef,
}

pub enum TableFuncSourceLocal {
    Done,
    Series {
        elem_type: DataType,
        with_ordinality: bool,
        cur: i128,
        stop: i128,
        step: i128,
        ord: i64,
    },
    Unnest {
        with_ordinality: bool,
        lists: Vec<Option<Vec<Value>>>,
        max_len: usize,
        pos: usize,
    },
}

impl TableFuncSource {
    pub fn new(
        kind: TableFuncKind,
        args: Vec<BoundExpr>,
        func_output_types: Vec<DataType>,
        output_schema: SchemaRef,
    ) -> Self {
        Self {
            kind,
            args,
            func_output_types,
            output_schema,
        }
    }
}

impl PipelineSource for TableFuncSource {
    type LocalState = TableFuncSourceLocal;

    fn init_local(&self, ctx: &ExecContext<'_>) -> Result<Self::LocalState> {
        match self.kind {
            TableFuncKind::GenerateSeries {
                elem_type,
                with_ordinality,
            } => {
                let Some((start, stop, step)) = series_range(&self.args, elem_type, ctx.params)?
                else {
                    return Ok(TableFuncSourceLocal::Done);
                };
                Ok(TableFuncSourceLocal::Series {
                    elem_type,
                    with_ordinality,
                    cur: start,
                    stop,
                    step,
                    ord: 1,
                })
            }
            TableFuncKind::Unnest { with_ordinality } => {
                let mut lists = Vec::with_capacity(self.args.len());
                let mut max_len = 0usize;
                for arg in &self.args {
                    let v = eval_expr(arg, &[], ctx.params)?;
                    match v {
                        Value::Null => lists.push(None),
                        Value::List { values, .. } => {
                            max_len = max_len.max(values.len());
                            lists.push(Some(values));
                        }
                        other => {
                            return Err(Error::SqlExec(format!(
                                "unnest expects array argument, got {}",
                                other.type_name()
                            )));
                        }
                    }
                }
                if max_len == 0 {
                    return Ok(TableFuncSourceLocal::Done);
                }
                Ok(TableFuncSourceLocal::Unnest {
                    with_ordinality,
                    lists,
                    max_len,
                    pos: 0,
                })
            }
        }
    }

    fn next_batch(
        &self,
        local: &mut Self::LocalState,
        ctx: &ExecContext<'_>,
    ) -> Result<Option<ExecBatch>> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let chunk_rows = ctx.target_batch_size().max(1);
        match local {
            TableFuncSourceLocal::Done => Ok(None),
            TableFuncSourceLocal::Series {
                elem_type,
                with_ordinality,
                cur,
                stop,
                step,
                ord,
            } => {
                if !series_has_more(*cur, *stop, *step) {
                    *local = TableFuncSourceLocal::Done;
                    return Ok(None);
                }
                let mut vals = Vec::with_capacity(chunk_rows);
                let mut ords = with_ordinality.then(|| Vec::with_capacity(chunk_rows));
                while vals.len() < chunk_rows && series_has_more(*cur, *stop, *step) {
                    vals.push(*cur);
                    if let Some(o) = ords.as_mut() {
                        o.push(*ord);
                    }
                    *ord += 1;
                    *cur += *step;
                }
                let mut cols = Vec::with_capacity(1 + usize::from(*with_ordinality));
                cols.push(build_series_array(*elem_type, &vals)?);
                if let Some(o) = ords {
                    cols.push(Arc::new(Int64Array::from(o)));
                }
                if !series_has_more(*cur, *stop, *step) {
                    *local = TableFuncSourceLocal::Done;
                }
                let rb = RecordBatch::try_new(Arc::clone(&self.output_schema), cols)?;
                Ok(Some(ExecBatch::new(rb)))
            }
            TableFuncSourceLocal::Unnest {
                with_ordinality,
                lists,
                max_len,
                pos,
            } => {
                if *pos >= *max_len {
                    *local = TableFuncSourceLocal::Done;
                    return Ok(None);
                }
                let end = (*pos + chunk_rows).min(*max_len);
                let n = end - *pos;
                let mut cols: Vec<ArrayRef> =
                    Vec::with_capacity(lists.len() + usize::from(*with_ordinality));
                for (k, list_opt) in lists.iter().enumerate() {
                    let elem_ty = self.func_output_types[k];
                    let mut slice = Vec::with_capacity(n);
                    for i in *pos..end {
                        let v = list_opt
                            .as_ref()
                            .and_then(|vs| vs.get(i))
                            .cloned()
                            .unwrap_or(Value::Null);
                        slice.push(v);
                    }
                    cols.push(values_to_arrow_array(&slice, elem_ty)?);
                }
                if *with_ordinality {
                    let ords: Vec<i64> = ((*pos + 1)..=end).map(|i| i as i64).collect();
                    cols.push(Arc::new(Int64Array::from(ords)));
                }
                *pos = end;
                if *pos >= *max_len {
                    *local = TableFuncSourceLocal::Done;
                }
                let rb = RecordBatch::try_new(Arc::clone(&self.output_schema), cols)?;
                Ok(Some(ExecBatch::new(rb)))
            }
        }
    }

    fn is_exhausted(&self, local: &Self::LocalState) -> bool {
        matches!(local, TableFuncSourceLocal::Done)
    }
}

/// Streaming flat-map [`VectorizedOp`] (`can_amplify = true`) for correlated / `LATERAL`
/// `generate_series` and `unnest [WITH ORDINALITY]`.
#[derive(Debug, Clone)]
pub struct TableFuncOp {
    kind: TableFuncKind,
    args: Vec<VecExpr>,
    func_output_types: Vec<DataType>,
    output_schema: SchemaRef,
}

impl TableFuncOp {
    pub fn new(
        kind: TableFuncKind,
        args: Vec<VecExpr>,
        func_output_types: Vec<DataType>,
        output_schema: SchemaRef,
    ) -> Self {
        Self {
            kind,
            args,
            func_output_types,
            output_schema,
        }
    }

    fn emit_chunk(
        &self,
        input_batch: &ExecBatch,
        in_indices: &mut Vec<u32>,
        extra_cols: Vec<ArrayRef>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        let indices = std::mem::take(in_indices);
        // A row with a long array is copied for every element, so a chunk has fewer rows then.
        let mut parts = Vec::new();
        let (mut start, mut bytes) = (0, 0usize);
        if has_long_columns(&input_batch.batch) {
            for (i, &row) in indices.iter().enumerate() {
                let more = row_long_bytes(&input_batch.batch, row as usize);
                if i > start && bytes.saturating_add(more) > MAX_CHUNK_BYTES {
                    parts.push(start..i);
                    (start, bytes) = (i, 0);
                }
                bytes = bytes.saturating_add(more);
            }
        }
        parts.push(start..indices.len());
        for part in parts {
            stop::check()?;
            let extra = extra_cols
                .iter()
                .map(|column| column.slice(part.start, part.len()))
                .collect();
            if !self.emit_rows(input_batch, &indices[part], extra, emit)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn emit_rows(
        &self,
        input_batch: &ExecBatch,
        indices: &[u32],
        extra_cols: Vec<ArrayRef>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        let left_taken = input_batch.take(&UInt32Array::from(indices.to_vec()))?;
        let mut cols = Vec::with_capacity(left_taken.batch.num_columns() + extra_cols.len());
        cols.extend(left_taken.batch.columns().iter().cloned());
        cols.extend(extra_cols);
        let rb = RecordBatch::try_new(Arc::clone(&self.output_schema), cols)?;
        let out = match left_taken.weights {
            Some(w) => ExecBatch::with_weights(rb, w)?,
            None => ExecBatch::new(rb),
        };
        emit(out)
    }
}

/// Bytes of the texts and arrays that the rows of one output chunk repeat.
const MAX_CHUNK_BYTES: usize = 1 << 20;

impl VectorizedOp for TableFuncOp {
    type LocalState = ();

    fn init_local(&self, _ctx: &ExecContext<'_>) -> Result<()> {
        Ok(())
    }

    fn can_amplify(&self) -> bool {
        true
    }

    fn process(
        &self,
        batch: ExecBatch,
        _local: &mut (),
        ctx: &ExecContext<'_>,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        self.expand(
            batch,
            ctx.params,
            ctx.target_batch_size(),
            || ctx.is_cancelled(),
            emit,
        )
    }
}

impl TableFuncOp {
    /// Shared by pipeline and incremental execution. The take in emit_chunk
    /// replicates each input weight along with the corresponding row.
    pub(crate) fn expand(
        &self,
        batch: ExecBatch,
        params: &[Value],
        target: usize,
        is_cancelled: impl Fn() -> bool,
        emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
    ) -> Result<bool> {
        if batch.is_empty() {
            return Ok(true);
        }
        let n = batch.num_rows();
        let max_rows = target.max(1);

        match self.kind {
            TableFuncKind::GenerateSeries {
                elem_type,
                with_ordinality,
            } => {
                let start_cv = self.args[0].eval(&batch.batch, params)?;
                let stop_cv = self.args[1].eval(&batch.batch, params)?;
                let step_cv = if self.args.len() == 3 {
                    Some(self.args[2].eval(&batch.batch, params)?)
                } else {
                    None
                };

                let mut in_indices: Vec<u32> = Vec::with_capacity(max_rows);
                let mut series_vals: Vec<i128> = Vec::with_capacity(max_rows);
                let mut ord_vals: Vec<i64> = if with_ordinality {
                    Vec::with_capacity(max_rows)
                } else {
                    Vec::new()
                };

                for row in 0..n {
                    let Some(start) =
                        value_to_series_i128(&start_cv.value_at(row)?, elem_type, false)?
                    else {
                        continue;
                    };
                    let Some(stop) =
                        value_to_series_i128(&stop_cv.value_at(row)?, elem_type, false)?
                    else {
                        continue;
                    };
                    let step = match &step_cv {
                        Some(scv) => {
                            match value_to_series_i128(&scv.value_at(row)?, elem_type, true)? {
                                Some(s) => s,
                                None => continue,
                            }
                        }
                        None => 1i128,
                    };
                    if step == 0 {
                        return Err(Error::SqlExec("generate_series step cannot be zero".into()));
                    }
                    let mut cur = start;
                    let mut ord = 1i64;
                    while series_has_more(cur, stop, step) {
                        in_indices.push(row as u32);
                        series_vals.push(cur);
                        if with_ordinality {
                            ord_vals.push(ord);
                        }
                        ord += 1;
                        cur += step;
                        if in_indices.len() >= max_rows {
                            if is_cancelled() {
                                return Err(Error::Cancelled);
                            }
                            let mut extra = Vec::with_capacity(1 + usize::from(with_ordinality));
                            extra.push(build_series_array(elem_type, &series_vals)?);
                            series_vals.clear();
                            if with_ordinality {
                                extra.push(Arc::new(Int64Array::from(std::mem::take(
                                    &mut ord_vals,
                                ))));
                            }
                            if !self.emit_chunk(&batch, &mut in_indices, extra, emit)? {
                                return Ok(false);
                            }
                        }
                    }
                }
                if !in_indices.is_empty() {
                    if is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    let mut extra = Vec::with_capacity(1 + usize::from(with_ordinality));
                    extra.push(build_series_array(elem_type, &series_vals)?);
                    if with_ordinality {
                        extra.push(Arc::new(Int64Array::from(ord_vals)));
                    }
                    if !self.emit_chunk(&batch, &mut in_indices, extra, emit)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
            TableFuncKind::Unnest { with_ordinality } => {
                let k_count = self.args.len();
                let mut list_refs: Vec<ArrayRef> = Vec::with_capacity(k_count);
                for (k, arg) in self.args.iter().enumerate() {
                    let list_ty = DataType::list_of(self.func_output_types[k])?;
                    let cv = arg.eval(&batch.batch, params)?;
                    list_refs.push(cv.into_array(n, list_ty)?);
                }
                let lists: Vec<&ListArray> = list_refs
                    .iter()
                    .map(|a| {
                        a.as_any()
                            .downcast_ref::<ListArray>()
                            .expect("unnest argument converted to ListArray")
                    })
                    .collect();

                let mut in_indices: Vec<u32> = Vec::with_capacity(max_rows);
                let mut elem_indices: Vec<Vec<Option<u32>>> =
                    (0..k_count).map(|_| Vec::with_capacity(max_rows)).collect();
                let mut ord_vals: Vec<i64> = if with_ordinality {
                    Vec::with_capacity(max_rows)
                } else {
                    Vec::new()
                };

                for row in 0..n {
                    let mut max_len = 0usize;
                    for l in &lists {
                        if !l.is_null(row) {
                            let offs = l.value_offsets();
                            let len_k = (offs[row + 1] - offs[row]) as usize;
                            max_len = max_len.max(len_k);
                        }
                    }
                    for j in 0..max_len {
                        in_indices.push(row as u32);
                        for (k, l) in lists.iter().enumerate() {
                            if l.is_null(row) {
                                elem_indices[k].push(None);
                            } else {
                                let offs = l.value_offsets();
                                let start = offs[row] as usize;
                                let len_k = (offs[row + 1] - offs[row]) as usize;
                                if j < len_k {
                                    elem_indices[k].push(Some((start + j) as u32));
                                } else {
                                    elem_indices[k].push(None);
                                }
                            }
                        }
                        if with_ordinality {
                            ord_vals.push((j + 1) as i64);
                        }
                        if in_indices.len() >= max_rows {
                            if is_cancelled() {
                                return Err(Error::Cancelled);
                            }
                            let mut extra =
                                Vec::with_capacity(k_count + usize::from(with_ordinality));
                            for (k, l) in lists.iter().enumerate() {
                                let idx_arr =
                                    UInt32Array::from(std::mem::take(&mut elem_indices[k]));
                                extra.push(take::take(l.values().as_ref(), &idx_arr, None)?);
                            }
                            if with_ordinality {
                                extra.push(Arc::new(Int64Array::from(std::mem::take(
                                    &mut ord_vals,
                                ))));
                            }
                            if !self.emit_chunk(&batch, &mut in_indices, extra, emit)? {
                                return Ok(false);
                            }
                        }
                    }
                }
                if !in_indices.is_empty() {
                    if is_cancelled() {
                        return Err(Error::Cancelled);
                    }
                    let mut extra = Vec::with_capacity(k_count + usize::from(with_ordinality));
                    for (k, l) in lists.iter().enumerate() {
                        let idx_arr = UInt32Array::from(std::mem::take(&mut elem_indices[k]));
                        extra.push(take::take(l.values().as_ref(), &idx_arr, None)?);
                    }
                    if with_ordinality {
                        extra.push(Arc::new(Int64Array::from(ord_vals)));
                    }
                    if !self.emit_chunk(&batch, &mut in_indices, extra, emit)? {
                        return Ok(false);
                    }
                }
                Ok(true)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU8;

    use super::*;
    use crate::sql::expr::ScalarFunc;
    use crate::types::ScalarType;

    fn series(elem_type: DataType, args: &[Value]) -> Option<f64> {
        let kind = TableFuncKind::GenerateSeries {
            elem_type,
            with_ordinality: false,
        };
        let args: Vec<_> = args.iter().cloned().map(BoundExpr::Literal).collect();
        known_rows(kind, &args, &[])
    }

    #[test]
    fn rows_of_a_series_are_calculated_up_to_both_ends_of_its_type() {
        use DataType::{Int32, Int64, Timestamp, UInt64};
        let int = |args: &[i64]| {
            let args: Vec<_> = args.iter().map(|&n| Value::Int64(n)).collect();
            series(Int64, &args)
        };
        for (args, rows) in [
            (&[1, 40_000][..], 40_000.0),
            (&[5, 5], 1.0),
            (&[5, 4], 0.0),
            (&[1, 10, 3], 4.0),
            (&[1, 9, 3], 3.0),
            (&[10, 1, -3], 4.0),
            (&[1, 10, -1], 0.0),
            (&[i64::MIN, i64::MAX], 2_f64.powi(64)),
            (&[i64::MAX, i64::MIN, i64::MIN], 2.0),
        ] {
            assert_eq!(int(args), Some(rows), "{args:?}");
        }
        // The execution reports these errors.
        assert_eq!(int(&[1, 10, 0]), None);
        assert_eq!(
            series(Int32, &[Value::Int32(1), Value::Int64(1 << 40)]),
            None
        );
        let text = Value::VarChar("1".into());
        assert_eq!(series(Int64, &[Value::Int64(1), text]), None);

        for at in 0..3 {
            let mut args = [1, 10, 1].map(Value::Int64);
            args[at] = Value::Null;
            assert_eq!(series(Int64, &args), Some(0.0));
        }
        let all = [Value::UInt64(0), Value::UInt64(u64::MAX)];
        assert_eq!(series(UInt64, &all), Some(2_f64.powi(64)));
        // Each quarter of an hour of a day, with both midnights.
        let day = [0, 86_400_000_000].map(Value::Timestamp);
        let args = [day[0].clone(), day[1].clone(), Value::Int64(900_000_000)];
        assert_eq!(series(Timestamp, &args), Some(97.0));
    }

    #[test]
    fn unnest_has_as_many_rows_as_its_longest_array() {
        let list = |values: std::ops::Range<i64>| Value::List {
            elem: ScalarType::Int64,
            depth: NonZeroU8::MIN,
            values: values.map(Value::Int64).collect(),
        };
        let kind = TableFuncKind::Unnest {
            with_ordinality: false,
        };
        let params = [list(0..7), Value::Null, Value::Int64(3)];
        let param = |index| BoundExpr::Param { index };
        let literal = |value| BoundExpr::Literal(value);
        for (args, rows) in [
            (vec![param(0)], Some(7.0)),
            (vec![param(1)], Some(0.0)),
            (vec![literal(list(0..2)), param(0), param(1)], Some(7.0)),
            (vec![literal(list(0..0))], Some(0.0)),
            // The execution reports these errors.
            (vec![param(0), param(2)], None),
            (vec![param(3)], None),
        ] {
            assert_eq!(known_rows(kind, &args, &params), rows, "{args:?}");
        }
        // A calculated array.
        let more = BoundExpr::ScalarFunc {
            func: ScalarFunc::ArrayAppend,
            args: vec![param(0), param(2)],
        };
        assert_eq!(known_rows(kind, &[more], &params), Some(8.0));
    }
}
