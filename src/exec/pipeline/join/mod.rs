//! Vectorized join operators supporting all `JoinKind`s (`Inner`, `Left`, `Full`, `Semi`, `Anti`,
//! `Cross`, `Single`, `Mark { is_in }`, `Asof`):
//! - `HashJoinBuildSink` + `HashJoinProbeOp` (flat-chain hash table, canonical numeric & `null_safe` keys)
//! - `NestedLoopJoinBuildSink` + `NestedLoopJoinProbeOp` (tiled vectorized non-equi / cross joins)
//! - `IndexNestedLoopJoinOp` (streaming secondary-index probe fast path)

use std::collections::HashSet;
use std::hash::BuildHasher;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, UInt64Type};
use arrow_array::{
    Array, ArrayRef, BooleanArray, Int64Array, PrimitiveArray, RecordBatch, UInt32Array,
    new_null_array,
};
use arrow_buffer::BooleanBuffer;
use arrow_schema::SchemaRef;
use arrow_select::{concat, take};

use crate::error::{Error, Result};
use crate::exec::batch::{
    BatchRowSizer, ExecBatch, PrepareStage, StagedBatch, compact_sparse_byte_view_record_batch,
    rows_to_record_batch, uncovered_batch_bytes, zero_col_record_batch,
};
use crate::exec::group_index::{FixedKey, KeyHash};
use crate::exec::keys::{JoinKeys, direct_fixed};
use crate::exec::pipeline::pressure::read_block_with_relief;
use crate::exec::pipeline::scan::coerce_index_eq_value;
use crate::exec::pipeline::sort::{cloned_value_heap_bytes, owned_column_bytes};
use crate::exec::pipeline::spool::SequentialSpillRuns;
use crate::exec::pipeline::{ExecContext, FlushStatus, PipelineSink, VectorizedOp};
use crate::exec::spill::run_file::{
    spill_gather_max_row_bytes, spill_gather_row_bytes, spill_schema_bytes,
    spill_write_row_headroom, spool_max_row_bytes,
};
use crate::exec::spill::workspace::{SpillWorkspace, admission_scope};
use crate::exec::spill::{
    BlockIndexEntry, MemoryPressure, MemoryReservation, PartitionHasher, RadixPartitionWriter,
    RunFileReader, RunFileWriter, RunWriteOptions, choose_partition_count,
    record_batch_memory_bytes,
};
use crate::exec::vec_expr::{ColumnarValue, VecExpr};
use crate::index::key::encode_scan_bounds;
use crate::sql::binder::JoinKind;

use crate::types::{DataType, IndexId, RowId, TableId, Value};

const EMPTY_SLOT: u32 = u32::MAX;
const MAX_GRACE_DEPTH: u32 = 4;

/// Acquire a join staging mutex, returning a structured error if poisoned.
#[inline]
fn lock_staged<'a, T>(m: &'a Mutex<T>, label: &str) -> Result<MutexGuard<'a, T>> {
    m.lock()
        .map_err(|_| Error::SqlExec(format!("{label} mutex poisoned")))
}

/// Validate that a batch row count fits in `u32` (so all `0..n` indices fit in `u32` without truncation).
#[inline]
pub(crate) fn checked_row_count_u32(n: usize, ctx: &str) -> Result<u32> {
    u32::try_from(n).map_err(|_| {
        Error::SqlExec(format!(
            "{ctx}: row count {n} exceeds maximum u32 index ({})",
            u32::MAX
        ))
    })
}

use crate::exec::join_core::{JoinRowEncoder, KeyFamily, encode_join_row_key, fallback_keys_equal};
#[cfg(test)]
fn encode_join_key_value(v: &Value, null_safe: bool, out: &mut Vec<u8>) -> bool {
    crate::exec::join_core::encode_join_key_value(v, null_safe, out, false)
}

/// Run `$body` with `$array` downcast to its fixed-width key type.
macro_rules! with_fixed_keys {
    ($array:expr, |$values:ident| $body:expr) => {
        match $array.data_type() {
            arrow_schema::DataType::Int32 => {
                let $values = $array.as_primitive::<Int32Type>();
                $body
            }
            arrow_schema::DataType::Int64 => {
                let $values = $array.as_primitive::<Int64Type>();
                $body
            }
            arrow_schema::DataType::UInt64 => {
                let $values = $array.as_primitive::<UInt64Type>();
                $body
            }
            other => Err(Error::InvalidSchema(format!(
                "typed join key cannot read a {other} column"
            ))),
        }
    };
}

/// Points in a recursive probe repartition where a test can change memory pressure.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ProbeRepartitionPoint {
    /// The probe block is read and its routing and write workspace is not yet funded.
    BeforeFunding,
    /// The workspace is funded and the block is routed; output and scatter follow.
    Funded,
    /// The routed block was written to the child probe partitions.
    Scattered,
}

#[cfg(test)]
type ProbeRepartitionHook = Box<dyn FnMut(ProbeRepartitionPoint)>;

#[cfg(test)]
thread_local! {
    static PROBE_REPARTITION_HOOK: std::cell::RefCell<Option<ProbeRepartitionHook>> =
        const { std::cell::RefCell::new(None) };
}

/// Report a probe repartition point to the test hook. Compiles to nothing outside tests.
macro_rules! probe_repartition_point {
    ($point:expr) => {
        #[cfg(test)]
        PROBE_REPARTITION_HOOK.with(|slot| {
            if let Some(hook) = slot.borrow_mut().as_mut() {
                hook($point);
            }
        });
    };
}

fn grace_workspace_refusal(bytes: usize, ctx: &ExecContext<'_>) -> Error {
    let mem = ctx.memory_manager();
    Error::MemoryLimitExceeded {
        requested: mem.used_bytes().saturating_add(bytes),
        limit: mem.limit_bytes(),
    }
}

/// Estimated output bytes of one compact index-probe row (fixed slot plus string payload).
fn compact_row_bytes(values: &[Value]) -> usize {
    values.iter().fold(0usize, |total, value| {
        let heap = match value {
            Value::VarChar(s) => s.len(),
            Value::VarBytes(b) => b.len(),
            _ => 0,
        };
        total.saturating_add(16).saturating_add(heap)
    })
}

pub(crate) fn concat_record_batches(
    schema: &SchemaRef,
    batches: &[RecordBatch],
) -> Result<RecordBatch> {
    if batches.is_empty() {
        return Ok(RecordBatch::new_empty(Arc::clone(schema)));
    }
    if batches.len() == 1 {
        let batch = &batches[0];
        if batch.schema_ref() == schema {
            return Ok(batch.clone());
        }
        if schema.fields().is_empty() {
            return zero_col_record_batch(Arc::clone(schema), batch.num_rows());
        }
        return Ok(RecordBatch::try_new(
            Arc::clone(schema),
            batch.columns().to_vec(),
        )?);
    }
    if schema.fields().is_empty() {
        let total = batches.iter().try_fold(0usize, |acc, b| {
            acc.checked_add(b.num_rows()).ok_or_else(|| {
                Error::SqlExec("concat_record_batches: total row count overflow".into())
            })
        })?;
        return zero_col_record_batch(Arc::clone(schema), total);
    }
    compact_sparse_byte_view_record_batch(concat::concat_batches(schema, batches)?)
}

/// Concatenate multiple `ExecBatch`es into `schema`, preserving `concat_record_batches`'s
/// schema rewrap semantics (e.g., across aliased/nullable `UNION ALL` inputs) while keeping
/// Z-set `weights` in lockstep (promoting unweighted batches to `+1` on mixed streams).
pub(crate) fn concat_exec_batches(schema: &SchemaRef, batches: &[ExecBatch]) -> Result<ExecBatch> {
    if batches.is_empty() {
        return Ok(ExecBatch::empty(Arc::clone(schema)));
    }
    if batches.len() == 1 {
        let single = &batches[0];
        let rb = concat_record_batches(schema, std::slice::from_ref(&single.batch))?;
        let eb = match &single.weights {
            Some(w) => ExecBatch::with_weights(rb, w.clone())?,
            None => ExecBatch::new(rb),
        };
        return eb.compact_sparse_views();
    }
    let total_rows = batches.iter().try_fold(0usize, |acc, b| {
        if let Some(w) = &b.weights {
            if w.len() != b.num_rows() {
                return Err(Error::InvalidSchema(format!(
                    "ExecBatch weight length {} does not match batch row count {}",
                    w.len(),
                    b.num_rows()
                )));
            }
            if w.null_count() != 0 {
                return Err(Error::InvalidSchema(format!(
                    "ExecBatch weights must not contain NULLs (found {})",
                    w.null_count()
                )));
            }
        }
        acc.checked_add(b.num_rows())
            .ok_or_else(|| Error::SqlExec("concat_exec_batches: total row count overflow".into()))
    })?;
    let batch = if schema.fields().is_empty() {
        zero_col_record_batch(Arc::clone(schema), total_rows)?
    } else {
        concat::concat_batches(schema, batches.iter().map(|b| &b.batch))?
    };
    let weights = if batches.iter().any(|b| b.weights.is_some()) {
        let mut merged = Vec::new();
        merged.try_reserve_exact(total_rows).map_err(|err| {
            Error::SqlExec(format!(
                "cannot allocate concatenated ExecBatch weights: {err}"
            ))
        })?;
        for b in batches {
            match &b.weights {
                Some(w) => merged.extend_from_slice(w.values().as_ref()),
                None => merged.resize(merged.len() + b.num_rows(), 1),
            }
        }
        Some(Int64Array::from(merged))
    } else {
        None
    };
    let detach_views = batches.iter().any(ExecBatch::is_charged_or_pinned);
    let eb = ExecBatch::from_optional_weights(batch, weights)?;
    if detach_views {
        eb.detach_fully()
    } else {
        eb.compact_sparse_views()
    }
}

/// Wrap a join output derived from `parents`, retaining exactly the parent owner groups whose
/// buffers `rb` still aliases and admitting the freshly allocated remainder (`F-003`, `F-004`).
///
/// With no charged or pinned parent this is a zero-overhead `ExecBatch::new`.
fn finalize_derived_join_batch(
    rb: RecordBatch,
    parents: &[&ExecBatch],
    ctx: &ExecContext<'_>,
    label: &'static str,
) -> Result<ExecBatch> {
    if !parents.iter().any(|p| p.is_charged_or_pinned()) {
        return Ok(ExecBatch::new(rb));
    }
    let groups: Vec<_> = parents.iter().flat_map(|p| p.owner_groups()).collect();
    let uncovered = uncovered_batch_bytes(&rb, None, &groups);
    let res = if uncovered > 0 {
        let mut res = ctx.reserve_memory(label);
        res.try_grow(uncovered)?;
        Some(res)
    } else {
        None
    };
    Ok(ExecBatch::from_derived(rb, None, parents, res))
}

/// Gather `left[left_indices] ++ right[right_indices]` into a temporary, non-escaping batch
/// (residual evaluation only).
fn build_combined_batch_raw(
    left_batch: &RecordBatch,
    right_batch: &RecordBatch,
    left_indices: &[u32],
    right_indices: &[u32],
    combined_schema: &SchemaRef,
) -> Result<RecordBatch> {
    debug_assert_eq!(left_indices.len(), right_indices.len());
    let n = left_indices.len();
    if combined_schema.fields().is_empty() {
        return zero_col_record_batch(Arc::clone(combined_schema), n);
    }
    let mut cols = Vec::with_capacity(combined_schema.fields().len());
    for (batch, indices) in [(left_batch, left_indices), (right_batch, right_indices)] {
        if batch.num_columns() == 0 {
            continue;
        }
        // Reuse a contiguous, dense range. Avoid pinning a large backing
        // for a small match set. The escaping caller retains both owners.
        if let Some(&start) = indices.first()
            && n >= batch.num_rows().div_ceil(2)
            && (start as usize).saturating_add(n) <= batch.num_rows()
            && indices
                .windows(2)
                .all(|p| p[0].checked_add(1) == Some(p[1]))
        {
            let slice = batch.slice(start as usize, n);
            let retained = record_batch_memory_bytes(&slice);
            if retained <= 4096
                || retained
                    <= crate::exec::spill::logical_record_batch_bytes(&slice).saturating_mul(2)
            {
                cols.extend_from_slice(slice.columns());
                #[cfg(test)]
                crate::exec::profile::event("join_slice", 0);
                continue;
            }
        }
        {
            let idx = UInt32Array::from(indices.to_vec());
            let taken = take::take_record_batch(batch, &idx)?;
            #[cfg(test)]
            crate::exec::profile::transfer("join_gather", batch, None, &taken, None);
            cols.extend_from_slice(taken.columns());
        }
    }
    Ok(RecordBatch::try_new(Arc::clone(combined_schema), cols)?)
}

/// Escaping `Inner` / `Cross` / `Left` output keeping both sides' owners (`F-003`).
fn build_combined_batch(
    left_batch: &ExecBatch,
    right_batch: &ExecBatch,
    left_indices: &[u32],
    right_indices: &[u32],
    combined_schema: &SchemaRef,
    ctx: &ExecContext<'_>,
) -> Result<ExecBatch> {
    let rb = build_combined_batch_raw(
        &left_batch.batch,
        &right_batch.batch,
        left_indices,
        right_indices,
        combined_schema,
    )?;
    finalize_derived_join_batch(rb, &[left_batch, right_batch], ctx, "join_output")
}

/// Escaping left rows padded with NULL right columns, keeping the left owner.
fn build_null_padded_left(
    left_batch: &ExecBatch,
    left_indices: &[u32],
    right_width: usize,
    output_schema: &SchemaRef,
    ctx: &ExecContext<'_>,
) -> Result<ExecBatch> {
    let n = left_indices.len();
    let rb = if output_schema.fields().is_empty() {
        zero_col_record_batch(Arc::clone(output_schema), n)?
    } else {
        let mut cols = Vec::with_capacity(output_schema.fields().len());
        if left_batch.num_columns() > 0 {
            let l_idx = UInt32Array::from(left_indices.to_vec());
            let lt = take::take_record_batch(&left_batch.batch, &l_idx)?;
            cols.extend_from_slice(lt.columns());
        }
        let left_width = left_batch.num_columns();
        for j in 0..right_width {
            let dt = output_schema.field(left_width + j).data_type();
            cols.push(new_null_array(dt, n));
        }
        RecordBatch::try_new(Arc::clone(output_schema), cols)?
    };
    finalize_derived_join_batch(rb, &[left_batch], ctx, "join_left_padded_output")
}

/// Escaping right rows padded with NULL left columns, keeping the right owner.
fn build_null_padded_right(
    right_batch: &ExecBatch,
    right_indices: &[u32],
    left_width: usize,
    output_schema: &SchemaRef,
    ctx: &ExecContext<'_>,
) -> Result<ExecBatch> {
    let n = right_indices.len();
    let rb = if output_schema.fields().is_empty() {
        zero_col_record_batch(Arc::clone(output_schema), n)?
    } else {
        let mut cols = Vec::with_capacity(output_schema.fields().len());
        for j in 0..left_width {
            let dt = output_schema.field(j).data_type();
            cols.push(new_null_array(dt, n));
        }
        if right_batch.num_columns() > 0 {
            let r_idx = UInt32Array::from(right_indices.to_vec());
            let rt = take::take_record_batch(&right_batch.batch, &r_idx)?;
            cols.extend_from_slice(rt.columns());
        }
        RecordBatch::try_new(Arc::clone(output_schema), cols)?
    };
    finalize_derived_join_batch(rb, &[right_batch], ctx, "join_right_padded_output")
}

/// Emit at most one bounded chunk of unmatched right rows from `right_batch`, advancing
/// `*cursor`. When `matched_right` is empty, every row of `right_batch` is treated as unmatched.
#[allow(clippy::too_many_arguments)]
fn step_unmatched_right_batch(
    right_batch: &ExecBatch,
    matched_right: &[u8],
    bit_offset: usize,
    cursor: &mut usize,
    left_width: usize,
    output_schema: &SchemaRef,
    chunk_size: usize,
    ctx: &ExecContext<'_>,
    emit: &mut dyn FnMut(ExecBatch) -> Result<bool>,
) -> Result<FlushStatus> {
    let n_right = right_batch.num_rows();
    if *cursor >= n_right {
        return Ok(FlushStatus::Done);
    }
    checked_row_count_u32(n_right, "join unmatched right batch")?;
    let sizer = BatchRowSizer::from_exec_batch(right_batch);
    let budget = join_byte_budget(ctx);
    let mut chunk = Vec::with_capacity(chunk_size.min(n_right - *cursor));
    let mut bytes = 0usize;
    let mut r = *cursor;
    while r < n_right {
        if (r & 1023) == 0 && ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let is_matched = !matched_right.is_empty() && bit_get(matched_right, bit_offset + r);
        if !is_matched {
            chunk.push(r as u32);
            bytes = bytes.saturating_add(sizer.row_bytes(r));
            r += 1;
            if chunk.len() >= chunk_size || bytes >= budget {
                break;
            }
        } else {
            r += 1;
        }
    }
    *cursor = r;
    if chunk.is_empty() {
        return Ok(FlushStatus::Done);
    }
    let padded = build_null_padded_right(right_batch, &chunk, left_width, output_schema, ctx)?
        .compact_sparse_views()?;
    if !emit(padded)? {
        return Ok(FlushStatus::Stopped);
    }
    if *cursor >= n_right {
        Ok(FlushStatus::Done)
    } else {
        Ok(FlushStatus::More)
    }
}

/// Escaping scalar (`Single`) join output: every left row plus its optional right match.
fn build_single_join_batch(
    left_batch: &ExecBatch,
    right_batch: &ExecBatch,
    right_matches: &[Option<u32>],
    output_schema: &SchemaRef,
    ctx: &ExecContext<'_>,
) -> Result<ExecBatch> {
    let n = left_batch.num_rows();
    let rb = if output_schema.fields().is_empty() {
        zero_col_record_batch(Arc::clone(output_schema), n)?
    } else {
        let mut cols = left_batch.batch.columns().to_vec();
        let left_width = left_batch.num_columns();
        let right_width = right_batch.num_columns();
        if right_width > 0 {
            if right_batch.num_rows() == 0 || right_matches.iter().all(Option::is_none) {
                for j in 0..right_width {
                    cols.push(new_null_array(
                        output_schema.field(left_width + j).data_type(),
                        n,
                    ));
                }
            } else {
                let r_idx = UInt32Array::from(right_matches.to_vec());
                for col in right_batch.batch.columns() {
                    cols.push(take::take(col.as_ref(), &r_idx, None)?);
                }
            }
        }
        RecordBatch::try_new(Arc::clone(output_schema), cols)?
    };
    finalize_derived_join_batch(rb, &[left_batch, right_batch], ctx, "join_single_output")
}

mod table;
pub use table::*;
mod build;
pub use build::*;
mod probe;
pub use probe::*;
mod grace;
use grace::*;
mod nlj;
mod repartition;
mod skew;
pub use nlj::*;
mod evaluator;
mod keyed;
pub(super) mod sip;
use evaluator::*;
pub(super) use keyed::{KeyedLookup, KeyedLookupBacking};
mod inlj;
pub use inlj::*;
pub mod temporal;
pub use temporal::*;
#[cfg(test)]
mod tests;
