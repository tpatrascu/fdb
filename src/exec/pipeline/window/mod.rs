//! Vectorized `WindowSink` sorting by `(PARTITION BY, ORDER BY)` and evaluating window
//! functions column-at-a-time (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD`,
//! `FIRST_VALUE`, `LAST_VALUE`, `COUNT(*)`, `COUNT`, `SUM`, `AVG`, `MIN`, `MAX`) with
//! O(N) prefix fast paths for `UNBOUNDED PRECEDING` frames.

mod frame;
use super::agg::RetractableFloatSum;
use frame::ReplayFrame;

use std::cmp::Ordering;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use arrow_array::builder::{BinaryViewBuilder, StringViewBuilder};
use arrow_array::{
    Array, ArrayRef, BinaryViewArray, BooleanArray, Float32Array, Float64Array, Int32Array,
    Int64Array, RecordBatch, StringViewArray, TimestampMicrosecondArray, UInt32Array, UInt64Array,
    new_null_array,
};
use arrow_buffer::ScalarBuffer;
use arrow_schema::{DataType as ArrowDataType, SchemaRef};
use arrow_select::take;

use crate::error::{Error, Result};
use crate::exec::batch::{
    BatchRowSizer, ExecBatch, PrepareStage, StagedBatch, value_to_array, zero_col_record_batch,
};
use crate::exec::pipeline::agg::encode_columnar_sort_key;
use crate::exec::pipeline::join::checked_row_count_u32;
use crate::exec::pipeline::sort::{
    SortKeySpec, SortLocal, SortRunKeys, SortShared, SpillGate, SpillKeyFamilies,
    compare_sort_values, concat_staged_batches, encode_order_keys, encode_partition_keys,
    staged_total_bytes, try_sort_by,
};
use crate::exec::pipeline::spool::{SequentialSpillRuns, SpoolBuffer};
use crate::exec::pipeline::{ExecContext, PipelineSink};
use crate::exec::spill::run_file::DecodedRunBlock;
use crate::exec::spill::{
    MemoryPressure, MemoryReservation, MergeCursor, MergeMode, MergeRunSource, RunFileReader,
    exec_batch_memory_bytes, reduce_sorted_runs,
};
use crate::exec::vec_expr::{ColumnarValue, VecExpr};
use crate::sql::binder::{WindowFrameBoundSpec, WindowFrameSpec, WindowFrameUnits, WindowFuncKind};
use crate::sql::types::{ColumnReader, coerce_value};
use crate::types::{DataType, OrdValue, Value};

/// Compiled vectorized window function specification.
#[derive(Debug, Clone)]
pub struct VecWindowFunc {
    pub func: WindowFuncKind,
    pub args: Vec<VecExpr>,
    pub frame: WindowFrameSpec,
    pub output_type: DataType,
}

pub type WindowLocal = SortLocal;

/// Validate window function specs, arities, frame bounds, and output types (shared by OLAP
/// `WindowSink` and DBSP `SpineWindowOp`).
pub(crate) fn validate_window_funcs(
    input_schema: &SchemaRef,
    output_schema: &SchemaRef,
    funcs: &[VecWindowFunc],
) -> Result<()> {
    let expected_fields = input_schema.fields().len() + funcs.len();
    if output_schema.fields().len() != expected_fields {
        return Err(Error::InvalidSchema(format!(
            "WindowSink output_schema has {} fields, expected {} ({} input + {} funcs)",
            output_schema.fields().len(),
            expected_fields,
            input_schema.fields().len(),
            funcs.len()
        )));
    }
    for (idx, wf) in funcs.iter().enumerate() {
        if wf.frame.units == WindowFrameUnits::Range
            && (matches!(
                wf.frame.start,
                WindowFrameBoundSpec::Preceding(_) | WindowFrameBoundSpec::Following(_)
            ) || matches!(
                wf.frame.end,
                WindowFrameBoundSpec::Preceding(_) | WindowFrameBoundSpec::Following(_)
            ))
        {
            return Err(Error::Unsupported(format!(
                "WindowSink function {idx} ({:?}): RANGE frame numeric PRECEDING/FOLLOWING bounds are not supported",
                wf.func
            )));
        }
        let valid_arity = match wf.func {
            WindowFuncKind::RowNumber
            | WindowFuncKind::Rank
            | WindowFuncKind::DenseRank
            | WindowFuncKind::CountStar => wf.args.is_empty(),
            WindowFuncKind::Lag | WindowFuncKind::Lead => (1..=3).contains(&wf.args.len()),
            WindowFuncKind::FirstValue
            | WindowFuncKind::LastValue
            | WindowFuncKind::Count
            | WindowFuncKind::Sum
            | WindowFuncKind::Avg
            | WindowFuncKind::Min
            | WindowFuncKind::Max => wf.args.len() == 1,
        };
        if !valid_arity {
            return Err(Error::InvalidSchema(format!(
                "WindowSink function {idx} ({:?}) has invalid argument count {}",
                wf.func,
                wf.args.len()
            )));
        }
        let valid_output_type = match wf.func {
            WindowFuncKind::RowNumber
            | WindowFuncKind::Rank
            | WindowFuncKind::DenseRank
            | WindowFuncKind::CountStar
            | WindowFuncKind::Count => wf.output_type == DataType::Int64,
            WindowFuncKind::Sum => matches!(
                wf.output_type,
                DataType::Int64 | DataType::UInt64 | DataType::Float64
            ),
            WindowFuncKind::Avg => wf.output_type == DataType::Float64,
            WindowFuncKind::Lag
            | WindowFuncKind::Lead
            | WindowFuncKind::FirstValue
            | WindowFuncKind::LastValue
            | WindowFuncKind::Min
            | WindowFuncKind::Max => true,
        };
        if !valid_output_type {
            return Err(Error::InvalidSchema(format!(
                "WindowSink function {idx} ({:?}) has unsupported output_type {:?}",
                wf.func, wf.output_type
            )));
        }
    }
    Ok(())
}

/// Shared single-partition window evaluator used by both OLAP `WindowSink` and DBSP
/// `SpineWindowOp`.
pub(crate) struct WindowPartitionEvaluator<'a> {
    pub input_schema: &'a SchemaRef,
    pub output_schema: &'a SchemaRef,
    pub order_by: &'a [SortKeySpec],
    pub funcs: &'a [VecWindowFunc],
}

mod sink;
pub use sink::*;
mod stream_eval;
use stream_eval::*;
mod partition;
pub(crate) use partition::*;
mod ram_eval;
use ram_eval::*;
#[cfg(test)]
mod tests;
