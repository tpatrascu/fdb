//! Out-of-core spine-backed incremental join operators:
//! - [`SpineBilinearJoinOp`] (`JoinKind::Inner`, `JoinKind::Cross`)
//! - [`SpineOuterJoinOp`] (`JoinKind::Left`)
//! - [`SpineSemiJoinOp`] (`JoinKind::Semi`, `JoinKind::Anti`)
//!
//! All join operators share canonical join-key encoding with OLAP `HashJoin`
//! ([`crate::exec::pipeline::join::encode_join_key_value`]), persist prefix Bloom policies via
//! [`BloomKeyExtractor::JoinPrefix`], stream in bounded batches through [`ColumnarSpine`] /
//! [`SpineSnapshot`], and stage all spine updates before WAL publication.

use std::cmp::Ordering;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, UInt32Array, new_null_array};
use arrow_schema::{Field, Schema, SchemaRef};
use arrow_select::take::take_record_batch;

use crate::cdc::codec::EncodedKeys;
use crate::dbsp::ops::{DeltaConsolidator, SpineFactory, take_rows_compact};
use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, compact_owned_byte_view_record_batch, zero_col_record_batch};
use crate::exec::pipeline::join::encode_join_key_value;
use crate::exec::spill::run_file::spill_gather_row_bytes;
use crate::exec::spill::{
    BloomKeyExtractor, ColumnarSpine, JOIN_NULL_SENTINEL, MemoryManager, PreparedSpineUpdate,
    ReservationKind, RetiredSpineResources, SortKeyDir, SpineKeySpec, SpineSnapshot, SpineStats,
    record_batch_memory_bytes,
};
use crate::exec::vec_expr::{ColumnarValue, VecExpr};
use crate::index::key::encode_row_key_columns;
use crate::sql::binder::JoinKind;
use crate::sql::types::parse_timestamp_micros;
use crate::types::{DataType, Value};

/// Pre-resolved equi-join key specification for one side of a join.
#[derive(Debug, Clone)]
pub struct JoinKeySpec {
    pub left_exprs: Vec<VecExpr>,
    pub right_exprs: Vec<VecExpr>,
    pub null_safe: Vec<bool>,
    /// Canonical Bloom key types (`None` if dynamic/untyped -> fall back to `BloomKeyExtractor::FullKey`).
    pub bloom_types: Option<Vec<DataType>>,
    /// Per-key flag: cast `VarChar` value to `Timestamp` via `parse_timestamp_micros`.
    pub left_cast_to_ts: Vec<bool>,
    pub right_cast_to_ts: Vec<bool>,
}

impl JoinKeySpec {
    pub fn empty() -> Self {
        Self {
            left_exprs: Vec::new(),
            right_exprs: Vec::new(),
            null_safe: Vec::new(),
            bloom_types: None,
            left_cast_to_ts: Vec::new(),
            right_cast_to_ts: Vec::new(),
        }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.left_exprs.is_empty()
    }

    pub fn bloom_extractor(&self) -> BloomKeyExtractor {
        match &self.bloom_types {
            Some(types) if !types.is_empty() => BloomKeyExtractor::JoinPrefix(types.clone()),
            _ => BloomKeyExtractor::FullKey,
        }
    }

    pub fn spine_key_spec(&self) -> SpineKeySpec {
        if self.is_empty() {
            SpineKeySpec::FullRow
        } else {
            let dirs = vec![
                SortKeyDir {
                    asc: true,
                    nulls_first: false,
                };
                self.left_exprs.len()
            ];
            SpineKeySpec::External {
                sort_dirs: dirs,
                bloom_extractor: self.bloom_extractor(),
            }
        }
    }

    /// Extract the join-key prefix bytes from a full spine key.
    ///
    /// When `eq_keys` is empty, every row shares the empty prefix `b""`.
    pub fn extract_prefix<'a>(&self, full_key: &'a [u8]) -> Result<&'a [u8]> {
        if self.is_empty() {
            return Ok(&[]);
        }
        if full_key.first() == Some(&JOIN_NULL_SENTINEL) {
            return Ok(&full_key[..1]);
        }
        match &self.bloom_types {
            Some(types) => BloomKeyExtractor::JoinPrefix(types.clone()).extract_prefix(full_key),
            None => scan_dynamic_join_prefix(full_key, self.left_exprs.len()),
        }
    }
}

/// Scan `num_keys` self-delimiting join-key components when static types were unavailable.
fn scan_dynamic_join_prefix(full_key: &[u8], num_keys: usize) -> Result<&[u8]> {
    if full_key.first() == Some(&JOIN_NULL_SENTINEL) {
        return Ok(&full_key[..1]);
    }
    let mut pos = 0usize;
    for _ in 0..num_keys {
        let tag = *full_key
            .get(pos)
            .ok_or_else(|| Error::InvalidSchema("truncated join key prefix".into()))?;
        pos += 1;
        match tag {
            0x00 => {}
            0x10..=0x12 => {
                if pos.checked_add(8).is_none_or(|end| end > full_key.len()) {
                    return Err(Error::InvalidSchema(
                        "truncated numeric join key component".into(),
                    ));
                }
                pos += 8;
            }
            0x20 => {
                // `encode_value` writes TAG_NON_NULL followed by payload. Since dynamic types
                // shouldn't occur for valid SQL columns (all columns are typed), reject cleanly.
                return Err(Error::InvalidSchema(
                    "untyped non-numeric join key prefix cannot be scanned".into(),
                ));
            }
            other => {
                return Err(Error::InvalidSchema(format!(
                    "invalid join key tag 0x{other:02x}"
                )));
            }
        }
    }
    Ok(&full_key[..pos])
}

/// Check join key compatibility between two optional inferred SQL types and return
/// `(canonical_bloom_type, left_cast_to_ts, right_cast_to_ts)`.
pub fn resolve_join_key_pair(
    left_ty: Option<DataType>,
    right_ty: Option<DataType>,
) -> Result<(Option<DataType>, bool, bool)> {
    let is_num = |dt: DataType| {
        matches!(
            dt,
            DataType::Int32
                | DataType::Int64
                | DataType::UInt64
                | DataType::Float32
                | DataType::Float64
        )
    };
    match (left_ty, right_ty) {
        (Some(l), Some(r)) if is_num(l) && is_num(r) => Ok((Some(DataType::Float64), false, false)),
        (Some(DataType::Timestamp), Some(DataType::VarChar)) => {
            Ok((Some(DataType::Timestamp), false, true))
        }
        (Some(DataType::VarChar), Some(DataType::Timestamp)) => {
            Ok((Some(DataType::Timestamp), true, false))
        }
        (Some(l), Some(r)) if l == r => Ok((Some(l), false, false)),
        (Some(l), None) | (None, Some(l)) => Ok((Some(l), false, false)),
        (None, None) => Ok((Some(DataType::Int64), false, false)),
        (Some(l), Some(r)) => Err(Error::SqlExec(format!(
            "cannot compare {} and {}",
            l.name(),
            r.name()
        ))),
    }
}

/// Evaluate join equi-keys on `batch` and build `(filtered_batch, EncodedKeys)` where each key is
/// `canonical_join_prefix || full_row_tiebreaker`.
///
/// When `keep_null_sentinel == false`, rows with a NULL non-`null_safe` key are dropped because
/// they can never match. When `keep_null_sentinel == true`, those rows are retained under
/// `[JOIN_NULL_SENTINEL] || full_row_tiebreaker` so `Left`/`Anti` joins emit exact unmatched rows.
pub(crate) fn encode_join_side_keys(
    batch: &ExecBatch,
    key_exprs: &[VecExpr],
    null_safe: &[bool],
    cast_to_ts: &[bool],
    expected_types: Option<&[DataType]>,
    keep_null_sentinel: bool,
) -> Result<Option<(ExecBatch, EncodedKeys)>> {
    let n = batch.num_rows();
    if n == 0 {
        return Ok(None);
    }
    let row_ties = encode_row_key_columns(&batch.batch)?;
    if key_exprs.is_empty() {
        let keys = EncodedKeys::from_row_keys(&row_ties)?;
        return Ok(Some((batch.clone(), keys)));
    }

    let mut evaled: Vec<ColumnarValue> = Vec::with_capacity(key_exprs.len());
    for expr in key_exprs {
        evaled.push(expr.eval(&batch.batch, &[])?);
    }

    let mut kept_indices: Vec<u32> = Vec::with_capacity(n);
    let mut kept_keys: Vec<Vec<u8>> = Vec::with_capacity(n);
    let mut all_kept = true;
    let mut prefix_buf = Vec::with_capacity(32);

    for (row, tie) in row_ties.iter().enumerate().take(n) {
        prefix_buf.clear();
        let mut is_null_non_matching = false;
        for k in 0..evaled.len() {
            let mut val = evaled[k].value_at(row)?;
            if cast_to_ts.get(k).copied().unwrap_or(false)
                && let Value::VarChar(ref s) = val
            {
                val = Value::Timestamp(parse_timestamp_micros(s)?);
            }
            if let Some(types) = expected_types
                && !matches!(val, Value::Null)
            {
                validate_join_key_runtime_type(&val, types[k])?;
            }
            let ns = null_safe.get(k).copied().unwrap_or(false);
            if !encode_join_key_value(&val, ns, &mut prefix_buf) {
                is_null_non_matching = true;
                break;
            }
        }
        if is_null_non_matching {
            if keep_null_sentinel {
                let mut full = Vec::with_capacity(1 + tie.len());
                full.push(JOIN_NULL_SENTINEL);
                full.extend_from_slice(tie);
                kept_indices.push(row as u32);
                kept_keys.push(full);
            } else {
                all_kept = false;
            }
        } else {
            let mut full = Vec::with_capacity(prefix_buf.len() + tie.len());
            full.extend_from_slice(&prefix_buf);
            full.extend_from_slice(tie);
            kept_indices.push(row as u32);
            kept_keys.push(full);
        }
    }

    if kept_indices.is_empty() {
        return Ok(None);
    }
    let out_batch = if all_kept {
        batch.clone()
    } else {
        let idx_arr = UInt32Array::from(kept_indices);
        batch.take(&idx_arr)?.compact_sparse_views()?
    };
    let keys = EncodedKeys::from_row_keys(&kept_keys)?;
    Ok(Some((out_batch, keys)))
}

fn validate_join_key_runtime_type(val: &Value, expected: DataType) -> Result<()> {
    let is_num_dt = |dt: DataType| {
        matches!(
            dt,
            DataType::Int32
                | DataType::Int64
                | DataType::UInt64
                | DataType::Float32
                | DataType::Float64
        )
    };
    let is_num_val = matches!(
        val,
        Value::Int32(_)
            | Value::Int64(_)
            | Value::UInt64(_)
            | Value::Float32(_)
            | Value::Float64(_)
    );
    if is_num_dt(expected) {
        if is_num_val {
            return Ok(());
        }
    } else {
        let matches = matches!(
            (expected, val),
            (DataType::Bool, Value::Bool(_))
                | (DataType::Timestamp, Value::Timestamp(_))
                | (DataType::VarChar, Value::VarChar(_))
                | (DataType::VarBytes, Value::VarBytes(_))
        );
        if matches {
            return Ok(());
        }
    }
    Err(Error::SqlExec(format!(
        "cannot compare {} and {}",
        val.type_name(),
        expected.name()
    )))
}

pub(crate) fn concat_schemas(left: &SchemaRef, right: &SchemaRef) -> SchemaRef {
    let mut fields: Vec<Field> = Vec::with_capacity(left.fields().len() + right.fields().len());
    for f in left.fields() {
        fields.push(f.as_ref().clone());
    }
    for f in right.fields() {
        fields.push(f.as_ref().clone());
    }
    Arc::new(Schema::new(fields))
}

/// Evaluate optional residual predicates on a joined `RecordBatch`, returning matching row indices
/// (or `None` if all rows match when `residual.is_empty()`).
fn eval_residual_mask(batch: &RecordBatch, residual: &[VecExpr]) -> Result<Option<Vec<u32>>> {
    if residual.is_empty() || batch.num_rows() == 0 {
        return Ok(None);
    }
    let n = batch.num_rows();
    let mut keep = vec![true; n];
    for pred in residual {
        let cv = pred.eval(batch, &[])?;
        match cv {
            ColumnarValue::Scalar(Value::Bool(true)) => {}
            ColumnarValue::Scalar(Value::Bool(false) | Value::Null) => {
                return Ok(Some(Vec::new()));
            }
            ColumnarValue::Array(arr) => {
                let bools = arr.as_any().downcast_ref::<BooleanArray>().ok_or_else(|| {
                    Error::SqlExec("join residual predicate must evaluate to BOOL".into())
                })?;
                for (i, slot) in keep.iter_mut().enumerate() {
                    if *slot && (bools.is_null(i) || !bools.value(i)) {
                        *slot = false;
                    }
                }
            }
            ColumnarValue::Dynamic(vals) => {
                for (i, slot) in keep.iter_mut().enumerate() {
                    if *slot {
                        match vals[i] {
                            Value::Bool(true) => {}
                            Value::Bool(false) | Value::Null => *slot = false,
                            ref other => {
                                return Err(Error::SqlExec(format!(
                                    "join residual predicate evaluated to {}, expected BOOL",
                                    other.type_name()
                                )));
                            }
                        }
                    }
                }
            }
            ColumnarValue::Scalar(other) => {
                return Err(Error::SqlExec(format!(
                    "join residual predicate evaluated to {}, expected BOOL",
                    other.type_name()
                )));
            }
        }
    }
    let mut indices = Vec::new();
    for (i, &k) in keep.iter().enumerate() {
        if k {
            indices.push(i as u32);
        }
    }
    Ok(Some(indices))
}

/// Build a joined `RecordBatch` from `left_rb[left_indices]` and `right_rb[right_indices]`.
fn build_joined_batch(
    output_schema: &SchemaRef,
    left_rb: &RecordBatch,
    right_rb: &RecordBatch,
    left_indices: &[u32],
    right_indices: &[u32],
) -> Result<RecordBatch> {
    let n = left_indices.len();
    debug_assert_eq!(n, right_indices.len());
    if n == 0 {
        return Ok(RecordBatch::new_empty(Arc::clone(output_schema)));
    }
    if output_schema.fields().is_empty() {
        return zero_col_record_batch(Arc::clone(output_schema), n);
    }
    let l_idx = UInt32Array::from(left_indices.to_vec());
    let r_idx = UInt32Array::from(right_indices.to_vec());
    let mut cols: Vec<ArrayRef> =
        Vec::with_capacity(left_rb.num_columns() + right_rb.num_columns());
    if left_rb.num_columns() > 0 {
        let lt = take_record_batch(left_rb, &l_idx)?;
        cols.extend(lt.columns().iter().cloned());
    }
    if right_rb.num_columns() > 0 {
        let rt = take_record_batch(right_rb, &r_idx)?;
        cols.extend(rt.columns().iter().cloned());
    }
    let joined = RecordBatch::try_new(Arc::clone(output_schema), cols)?;
    compact_owned_byte_view_record_batch(joined)
}

/// Build a NULL-padded right-side `RecordBatch` `(left_rb, NULL_R)` for `JoinKind::Left`.
fn build_left_null_padded_batch(
    output_schema: &SchemaRef,
    left_rb: &RecordBatch,
    right_schema: &SchemaRef,
) -> Result<RecordBatch> {
    let n = left_rb.num_rows();
    if n == 0 {
        return Ok(RecordBatch::new_empty(Arc::clone(output_schema)));
    }
    if output_schema.fields().is_empty() {
        return zero_col_record_batch(Arc::clone(output_schema), n);
    }
    let mut cols: Vec<ArrayRef> =
        Vec::with_capacity(left_rb.num_columns() + right_schema.fields().len());
    cols.extend(left_rb.columns().iter().cloned());
    for field in right_schema.fields() {
        cols.push(new_null_array(field.data_type(), n));
    }
    RecordBatch::try_new(Arc::clone(output_schema), cols).map_err(Into::into)
}

/// Stream a tiled inner/cross join of `probe_snap` against `build_snap` into `consolidator`.
///
/// Rows whose prefix equals `[JOIN_NULL_SENTINEL]` are skipped automatically.
#[allow(clippy::too_many_arguments)]
fn emit_inner_join_probe(
    probe_snap: &SpineSnapshot,
    build_snap: &SpineSnapshot,
    probe_is_left: bool,
    keys: &JoinKeySpec,
    residual: &[VecExpr],
    output_schema: &SchemaRef,
    target_batch_size: usize,
    memory: &Arc<MemoryManager>,
    consolidator: &mut DeltaConsolidator,
) -> Result<()> {
    if probe_snap.is_physically_empty() || build_snap.is_physically_empty() {
        return Ok(());
    }
    let cancelled = AtomicBool::new(false);
    let mut probe_iter = probe_snap.scan_all(&cancelled)?;
    let tile_limit = target_batch_size.max(1);
    let tile_byte_cap = (memory.limit_bytes() / 16)
        .clamp(16 * 1024, 256 * 1024)
        .min((memory.limit_bytes() / 4).max(1));

    let mut left_idx_buf: Vec<u32> = Vec::with_capacity(tile_limit.min(4096));
    let mut right_idx_buf: Vec<u32> = Vec::with_capacity(tile_limit.min(4096));
    let mut weight_buf: Vec<i128> = Vec::with_capacity(tile_limit.min(4096));
    let mut tile_est_bytes = 0usize;

    while let Some((pb, pkeys)) = probe_iter.next_batch()? {
        let pn = pb.num_rows();
        if pn == 0 {
            continue;
        }
        let pws = pb.weights_slice();
        let probe_row_bytes: Vec<usize> = (0..pn)
            .map(|r| spill_gather_row_bytes(&pb.batch, r).max(8))
            .collect();
        let mut group_start = 0usize;
        while group_start < pn {
            let prefix = keys.extract_prefix(pkeys.key_at(group_start))?;
            let mut group_end = group_start + 1;
            while group_end < pn {
                let next_prefix = keys.extract_prefix(pkeys.key_at(group_end))?;
                if next_prefix != prefix {
                    break;
                }
                group_end += 1;
            }
            if !keys.is_empty() && prefix == [JOIN_NULL_SENTINEL] {
                group_start = group_end;
                continue;
            }

            let mut build_iter = if keys.is_empty() {
                build_snap.scan_all(&cancelled)?
            } else {
                build_snap.seek_prefix_iter(prefix, &cancelled)?
            };
            while let Some((bb, _)) = build_iter.next_batch()? {
                let bn = bb.num_rows();
                if bn == 0 {
                    continue;
                }
                let bws = bb.weights_slice();
                let build_row_bytes: Vec<usize> = (0..bn)
                    .map(|r| spill_gather_row_bytes(&bb.batch, r).max(8))
                    .collect();
                let (left_rb, right_rb) = if probe_is_left {
                    (&pb.batch, &bb.batch)
                } else {
                    (&bb.batch, &pb.batch)
                };

                for p_row in group_start..group_end {
                    let pw = i128::from(pws.map_or(1i64, |s| s[p_row]));
                    if pw == 0 {
                        continue;
                    }
                    let prb = probe_row_bytes[p_row];
                    for b_row in 0..bn {
                        let bw = i128::from(bws.map_or(1i64, |s| s[b_row]));
                        if bw == 0 {
                            continue;
                        }
                        let prod = pw
                            .checked_mul(bw)
                            .ok_or_else(|| Error::SqlExec("JOIN weight overflow".into()))?;
                        let pair_bytes = prb
                            .saturating_add(build_row_bytes[b_row])
                            .saturating_add(24);
                        if !weight_buf.is_empty()
                            && tile_est_bytes.saturating_add(pair_bytes) > tile_byte_cap
                        {
                            flush_join_tile(
                                output_schema,
                                left_rb,
                                right_rb,
                                &left_idx_buf,
                                &right_idx_buf,
                                &weight_buf,
                                tile_est_bytes,
                                residual,
                                memory,
                                consolidator,
                            )?;
                            left_idx_buf.clear();
                            right_idx_buf.clear();
                            weight_buf.clear();
                            tile_est_bytes = 0;
                        }
                        if probe_is_left {
                            left_idx_buf.push(p_row as u32);
                            right_idx_buf.push(b_row as u32);
                        } else {
                            left_idx_buf.push(b_row as u32);
                            right_idx_buf.push(p_row as u32);
                        }
                        weight_buf.push(prod);
                        tile_est_bytes = tile_est_bytes.saturating_add(pair_bytes);

                        if weight_buf.len() >= tile_limit || tile_est_bytes >= tile_byte_cap {
                            flush_join_tile(
                                output_schema,
                                left_rb,
                                right_rb,
                                &left_idx_buf,
                                &right_idx_buf,
                                &weight_buf,
                                tile_est_bytes,
                                residual,
                                memory,
                                consolidator,
                            )?;
                            left_idx_buf.clear();
                            right_idx_buf.clear();
                            weight_buf.clear();
                            tile_est_bytes = 0;
                        }
                    }
                }
                if !weight_buf.is_empty() {
                    flush_join_tile(
                        output_schema,
                        left_rb,
                        right_rb,
                        &left_idx_buf,
                        &right_idx_buf,
                        &weight_buf,
                        tile_est_bytes,
                        residual,
                        memory,
                        consolidator,
                    )?;
                    left_idx_buf.clear();
                    right_idx_buf.clear();
                    weight_buf.clear();
                    tile_est_bytes = 0;
                }
            }
            group_start = group_end;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn flush_join_tile(
    output_schema: &SchemaRef,
    left_rb: &RecordBatch,
    right_rb: &RecordBatch,
    left_idx: &[u32],
    right_idx: &[u32],
    weights: &[i128],
    est_bytes: usize,
    residual: &[VecExpr],
    memory: &Arc<MemoryManager>,
    consolidator: &mut DeltaConsolidator,
) -> Result<()> {
    let mut tile_res = memory.reserve_with_kind("dbsp_join_tile", ReservationKind::Spine, None);
    if let Err(Error::MemoryLimitExceeded { .. }) = tile_res.try_grow(est_bytes.max(64)) {
        drop(tile_res);
        if left_idx.len() > 1 {
            let mid = left_idx.len() / 2;
            let half_est = est_bytes.div_ceil(2);
            flush_join_tile(
                output_schema,
                left_rb,
                right_rb,
                &left_idx[..mid],
                &right_idx[..mid],
                &weights[..mid],
                half_est,
                residual,
                memory,
                consolidator,
            )?;
            return flush_join_tile(
                output_schema,
                left_rb,
                right_rb,
                &left_idx[mid..],
                &right_idx[mid..],
                &weights[mid..],
                half_est,
                residual,
                memory,
                consolidator,
            );
        }
        // Single-row tile exceeds remaining headroom: re-attempt exact admission or surface OOM.
        tile_res = memory.reserve_with_kind("dbsp_join_tile", ReservationKind::Spine, None);
        let _ = tile_res.try_grow(est_bytes.max(64));
    }
    let joined = build_joined_batch(output_schema, left_rb, right_rb, left_idx, right_idx)?;
    let _ = tile_res.resize(record_batch_memory_bytes(&joined));
    let res = match eval_residual_mask(&joined, residual)? {
        None => consolidator.push_wide_weighted_batch(joined, weights),
        Some(keep) if keep.is_empty() => Ok(()),
        Some(keep) => {
            let filtered_rb = take_rows_compact(output_schema, &joined, &keep)?;
            drop(joined);
            let _ = tile_res.resize(record_batch_memory_bytes(&filtered_rb));
            let filtered_ws: Vec<i128> = keep.iter().map(|&i| weights[i as usize]).collect();
            consolidator.push_wide_weighted_batch(filtered_rb, &filtered_ws)
        }
    };
    drop(tile_res);
    res
}

/// Cursor streaming distinct join-key prefixes in ascending order from a sorted `SpineSnapshot`.
struct DistinctPrefixIter<'a> {
    inner: crate::exec::spill::SpineScanIter<'a>,
    keys: &'a JoinKeySpec,
    cur_keys: Option<crate::exec::spill::OwnedEncodedKeys>,
    pos: usize,
    last_emitted: Option<Vec<u8>>,
}

impl<'a> DistinctPrefixIter<'a> {
    fn new(snap: &SpineSnapshot, keys: &'a JoinKeySpec, cancelled: &'a AtomicBool) -> Result<Self> {
        Ok(Self {
            inner: snap.scan_all(cancelled)?,
            keys,
            cur_keys: None,
            pos: 0,
            last_emitted: None,
        })
    }

    fn next_prefix(&mut self) -> Result<Option<Vec<u8>>> {
        loop {
            if let Some(ref enc) = self.cur_keys {
                while self.pos < enc.len() {
                    let prefix = self.keys.extract_prefix(enc.key_at(self.pos))?;
                    self.pos += 1;
                    if self.last_emitted.as_deref() != Some(prefix) {
                        let out = prefix.to_vec();
                        self.last_emitted = Some(out.clone());
                        return Ok(Some(out));
                    }
                }
                self.cur_keys = None;
                self.pos = 0;
            }
            match self.inner.next_batch()? {
                Some((eb, enc)) => {
                    if eb.is_empty() {
                        continue;
                    }
                    self.cur_keys = Some(enc);
                    self.pos = 0;
                }
                None => return Ok(None),
            }
        }
    }
}

/// Sum total consolidated right-side weight under `prefix`.
fn sum_right_weight_under_prefix(
    right_snap: &SpineSnapshot,
    prefix: &[u8],
    is_empty_keys: bool,
) -> Result<i128> {
    if right_snap.is_physically_empty() {
        return Ok(0);
    }
    let cancelled = AtomicBool::new(false);
    let mut iter = if is_empty_keys {
        right_snap.scan_all(&cancelled)?
    } else {
        right_snap.seek_prefix_iter(prefix, &cancelled)?
    };
    let mut total = 0i128;
    while let Some((eb, _)) = iter.next_batch()? {
        let ws = eb.weights_slice();
        for row in 0..eb.num_rows() {
            let w = i128::from(ws.map_or(1i64, |s| s[row]));
            total = total
                .checked_add(w)
                .ok_or_else(|| Error::SqlExec("JOIN right match count overflow".into()))?;
        }
    }
    Ok(total)
}

#[allow(clippy::too_many_arguments)]
fn eval_residual_tile_matches(
    joined_schema: &SchemaRef,
    left_rb: &RecordBatch,
    right_rb: &RecordBatch,
    l_idx: &[u32],
    r_idx: &[u32],
    est_bytes: usize,
    residual: &[VecExpr],
    memory: &Arc<MemoryManager>,
    matched: &mut [bool],
    remaining: &mut usize,
) -> Result<()> {
    let mut tile_res = memory.reserve_with_kind("dbsp_join_res_tile", ReservationKind::Spine, None);
    if let Err(Error::MemoryLimitExceeded { .. }) = tile_res.try_grow(est_bytes.max(64)) {
        drop(tile_res);
        if l_idx.len() > 1 {
            let mid = l_idx.len() / 2;
            let half_est = est_bytes.div_ceil(2);
            eval_residual_tile_matches(
                joined_schema,
                left_rb,
                right_rb,
                &l_idx[..mid],
                &r_idx[..mid],
                half_est,
                residual,
                memory,
                matched,
                remaining,
            )?;
            if *remaining == 0 {
                return Ok(());
            }
            return eval_residual_tile_matches(
                joined_schema,
                left_rb,
                right_rb,
                &l_idx[mid..],
                &r_idx[mid..],
                half_est,
                residual,
                memory,
                matched,
                remaining,
            );
        }
        tile_res = memory.reserve_with_kind("dbsp_join_res_tile", ReservationKind::Spine, None);
        let _ = tile_res.try_grow(est_bytes.max(64));
    }
    let joined = build_joined_batch(joined_schema, left_rb, right_rb, l_idx, r_idx)?;
    let _ = tile_res.resize(record_batch_memory_bytes(&joined));
    let hits = eval_residual_mask(&joined, residual)?;
    match hits {
        None => {
            for &li in l_idx {
                if !matched[li as usize] {
                    matched[li as usize] = true;
                    *remaining -= 1;
                }
            }
        }
        Some(keep) => {
            for k in keep {
                let li = l_idx[k as usize] as usize;
                if !matched[li] {
                    matched[li] = true;
                    *remaining -= 1;
                }
            }
        }
    }
    drop(joined);
    drop(tile_res);
    Ok(())
}

/// Determine for each row in `left_rb` whether it matches at least one positive-weight row in
/// `right_snap` under `prefix` and `residual`.
#[allow(clippy::too_many_arguments)]
fn compute_left_batch_residual_matches(
    left_rb: &RecordBatch,
    right_snap: &SpineSnapshot,
    prefix: &[u8],
    is_empty_keys: bool,
    residual: &[VecExpr],
    joined_schema: &SchemaRef,
    target_batch_size: usize,
    memory: &Arc<MemoryManager>,
) -> Result<Vec<bool>> {
    let ln = left_rb.num_rows();
    let mut matched = vec![false; ln];
    if ln == 0 || right_snap.is_physically_empty() {
        return Ok(matched);
    }
    let cancelled = AtomicBool::new(false);
    let mut remaining = ln;
    let mut right_iter = if is_empty_keys {
        right_snap.scan_all(&cancelled)?
    } else {
        right_snap.seek_prefix_iter(prefix, &cancelled)?
    };
    let tile_limit = target_batch_size.max(1);
    let tile_byte_cap = (memory.limit_bytes() / 16)
        .clamp(16 * 1024, 256 * 1024)
        .min((memory.limit_bytes() / 4).max(1));
    let left_row_bytes: Vec<usize> = (0..ln)
        .map(|r| spill_gather_row_bytes(left_rb, r).max(8))
        .collect();
    let mut l_idx_buf: Vec<u32> = Vec::with_capacity(tile_limit.min(4096));
    let mut r_idx_buf: Vec<u32> = Vec::with_capacity(tile_limit.min(4096));
    let mut tile_est_bytes = 0usize;

    while remaining > 0
        && let Some((rb, _)) = right_iter.next_batch()?
    {
        let rn = rb.num_rows();
        if rn == 0 {
            continue;
        }
        let rws = rb.weights_slice();
        let right_row_bytes: Vec<usize> = (0..rn)
            .map(|r| spill_gather_row_bytes(&rb.batch, r).max(8))
            .collect();
        for l_row in 0..ln {
            if matched[l_row] {
                continue;
            }
            let lrb = left_row_bytes[l_row];
            for r_row in 0..rn {
                let rw = rws.map_or(1i64, |s| s[r_row]);
                if rw <= 0 {
                    continue;
                }
                let pair_bytes = lrb.saturating_add(right_row_bytes[r_row]).saturating_add(8);
                if !l_idx_buf.is_empty()
                    && tile_est_bytes.saturating_add(pair_bytes) > tile_byte_cap
                {
                    eval_residual_tile_matches(
                        joined_schema,
                        left_rb,
                        &rb.batch,
                        &l_idx_buf,
                        &r_idx_buf,
                        tile_est_bytes,
                        residual,
                        memory,
                        &mut matched,
                        &mut remaining,
                    )?;
                    l_idx_buf.clear();
                    r_idx_buf.clear();
                    tile_est_bytes = 0;
                    if matched[l_row] || remaining == 0 {
                        break;
                    }
                }
                l_idx_buf.push(l_row as u32);
                r_idx_buf.push(r_row as u32);
                tile_est_bytes = tile_est_bytes.saturating_add(pair_bytes);
                if l_idx_buf.len() >= tile_limit || tile_est_bytes >= tile_byte_cap {
                    eval_residual_tile_matches(
                        joined_schema,
                        left_rb,
                        &rb.batch,
                        &l_idx_buf,
                        &r_idx_buf,
                        tile_est_bytes,
                        residual,
                        memory,
                        &mut matched,
                        &mut remaining,
                    )?;
                    l_idx_buf.clear();
                    r_idx_buf.clear();
                    tile_est_bytes = 0;
                    if matched[l_row] || remaining == 0 {
                        break;
                    }
                }
            }
            if remaining == 0 {
                break;
            }
        }
        if !l_idx_buf.is_empty() {
            eval_residual_tile_matches(
                joined_schema,
                left_rb,
                &rb.batch,
                &l_idx_buf,
                &r_idx_buf,
                tile_est_bytes,
                residual,
                memory,
                &mut matched,
                &mut remaining,
            )?;
            l_idx_buf.clear();
            r_idx_buf.clear();
            tile_est_bytes = 0;
        }
    }
    Ok(matched)
}

// ============================================================================
// SpineBilinearJoinOp (Inner & Cross)
// ============================================================================

pub struct PreparedJoinStep {
    left_update: PreparedSpineUpdate,
    right_update: PreparedSpineUpdate,
    out_delta: SpineSnapshot,
}

impl PreparedJoinStep {
    /// Retired spine owners pushed by every join operator's `apply_prepared_into`.
    pub const RETIRED_SPINE_COUNT: usize = 2;

    #[inline]
    pub fn out_delta(&self) -> &SpineSnapshot {
        &self.out_delta
    }
}

pub struct SpineBilinearJoinOp {
    kind: JoinKind,
    keys: JoinKeySpec,
    residual: Vec<VecExpr>,
    output_schema: SchemaRef,
    left_spine: ColumnarSpine,
    right_spine: ColumnarSpine,
}

impl SpineBilinearJoinOp {
    pub fn new(
        kind: JoinKind,
        left_schema: SchemaRef,
        right_schema: SchemaRef,
        keys: JoinKeySpec,
        residual: Vec<VecExpr>,
        factory: &SpineFactory,
    ) -> Result<Self> {
        if !matches!(kind, JoinKind::Inner | JoinKind::Cross) {
            return Err(Error::InvalidSchema(format!(
                "SpineBilinearJoinOp only supports Inner/Cross, got {kind:?}"
            )));
        }
        let output_schema = concat_schemas(&left_schema, &right_schema);
        let key_spec = keys.spine_key_spec();
        let left_spine = factory.create_spine(left_schema, key_spec.clone());
        let right_spine = factory.create_spine(right_schema, key_spec);
        Ok(Self {
            kind,
            keys,
            residual,
            output_schema,
            left_spine,
            right_spine,
        })
    }

    pub fn kind(&self) -> JoinKind {
        self.kind
    }

    pub fn prepare_step(
        &self,
        d_left: &SpineSnapshot,
        d_right: &SpineSnapshot,
        factory: &SpineFactory,
    ) -> Result<PreparedJoinStep> {
        if d_left.is_physically_empty() && d_right.is_physically_empty() {
            return Ok(PreparedJoinStep {
                left_update: self
                    .left_spine
                    .prepare_delta(&ExecBatch::empty(Arc::clone(self.left_spine.schema())))?,
                right_update: self
                    .right_spine
                    .prepare_delta(&ExecBatch::empty(Arc::clone(self.right_spine.schema())))?,
                out_delta: factory.empty_snapshot(Arc::clone(&self.output_schema)),
            });
        }

        let keys = &self.keys;
        let expected = keys.bloom_types.as_deref();
        let (staged_left_runs, staged_left_snap) =
            self.left_spine.stage_snapshot_with_keys(d_left, |eb| {
                encode_join_side_keys(
                    eb,
                    &keys.left_exprs,
                    &keys.null_safe,
                    &keys.left_cast_to_ts,
                    expected,
                    false,
                )
            })?;
        let (staged_right_runs, staged_right_snap) =
            self.right_spine.stage_snapshot_with_keys(d_right, |eb| {
                encode_join_side_keys(
                    eb,
                    &keys.right_exprs,
                    &keys.null_safe,
                    &keys.right_cast_to_ts,
                    expected,
                    false,
                )
            })?;

        let old_right_snap = self.right_spine.snapshot();
        let left_update = self
            .left_spine
            .prepare_from_staged_runs_inner(staged_left_runs, true)?;
        let right_update = self
            .right_spine
            .prepare_from_staged_runs_inner(staged_right_runs, true)?;
        let new_left_snap = left_update.snapshot();

        let mut consolidator = factory.create_temp_consolidator(Arc::clone(&self.output_schema));
        // Term 1: ΔA ⋈ I(B)_{t-1}
        emit_inner_join_probe(
            &staged_left_snap,
            &old_right_snap,
            true,
            &self.keys,
            &self.residual,
            &self.output_schema,
            factory.target_batch_size,
            &factory.memory,
            &mut consolidator,
        )?;
        // Term 2: I(A)_t ⋈ ΔB = (I(A)_{t-1} + ΔA) ⋈ ΔB
        emit_inner_join_probe(
            &staged_right_snap,
            &new_left_snap,
            false,
            &self.keys,
            &self.residual,
            &self.output_schema,
            factory.target_batch_size,
            &factory.memory,
            &mut consolidator,
        )?;

        let out_delta = consolidator.finish()?;
        Ok(PreparedJoinStep {
            left_update,
            right_update,
            out_delta,
        })
    }

    pub fn apply_prepared(
        &mut self,
        step: PreparedJoinStep,
    ) -> (SpineSnapshot, Vec<RetiredSpineResources>) {
        let mut retired = Vec::with_capacity(PreparedJoinStep::RETIRED_SPINE_COUNT);
        let out = self.apply_prepared_into(step, &mut retired);
        (out, retired)
    }

    /// [`Self::apply_prepared`] pushing retired owners into caller-provided storage with spare
    /// capacity for [`PreparedJoinStep::RETIRED_SPINE_COUNT`] entries (no Stage-3 allocation).
    pub fn apply_prepared_into(
        &mut self,
        step: PreparedJoinStep,
        retired: &mut Vec<RetiredSpineResources>,
    ) -> SpineSnapshot {
        retired.push(self.left_spine.apply_prepared(step.left_update));
        retired.push(self.right_spine.apply_prepared(step.right_update));
        step.out_delta
    }

    pub fn stats(&self) -> (SpineStats, SpineStats) {
        (self.left_spine.stats(), self.right_spine.stats())
    }

    pub fn flush_to_disk(&mut self, sync_data: bool) -> Result<()> {
        let _ = self.left_spine.flush_all_to_disk(sync_data)?;
        let _ = self.right_spine.flush_all_to_disk(sync_data)?;
        Ok(())
    }
}

// ============================================================================
// Shared Outer / Semi / Anti Match-Transition Engine
// ============================================================================

/// Mode controlling how match-status transitions on left rows emit into `consolidator`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeftTransitionMode {
    /// Emit `(l, NULL_R)` when unmatched (`!matched`). Also includes inner join pairs.
    LeftOuter,
    /// Emit `l` when matched (`matched`).
    Semi,
    /// Emit `l` when unmatched (`!matched`).
    Anti,
}

impl LeftTransitionMode {
    #[inline]
    fn emit_when_matched(self) -> bool {
        matches!(self, LeftTransitionMode::Semi)
    }
}

fn push_left_rows_delta(
    mode: LeftTransitionMode,
    left_rb: &RecordBatch,
    weights: &[i128],
    output_schema: &SchemaRef,
    right_schema: &SchemaRef,
    consolidator: &mut DeltaConsolidator,
) -> Result<()> {
    if left_rb.num_rows() == 0 {
        return Ok(());
    }
    match mode {
        LeftTransitionMode::LeftOuter => {
            let padded = build_left_null_padded_batch(output_schema, left_rb, right_schema)?;
            consolidator.push_wide_weighted_batch(padded, weights)
        }
        LeftTransitionMode::Semi | LeftTransitionMode::Anti => {
            consolidator.push_wide_weighted_batch(left_rb.clone(), weights)
        }
    }
}

/// Core shared preparation engine for `Left`, `Semi`, and `Anti` joins.
#[allow(clippy::too_many_arguments)]
fn prepare_match_transition_join(
    mode: LeftTransitionMode,
    left_spine: &ColumnarSpine,
    right_spine: &ColumnarSpine,
    keys: &JoinKeySpec,
    residual: &[VecExpr],
    joined_schema: &SchemaRef,
    output_schema: &SchemaRef,
    d_left: &SpineSnapshot,
    d_right: &SpineSnapshot,
    factory: &SpineFactory,
) -> Result<PreparedJoinStep> {
    if d_left.is_physically_empty() && d_right.is_physically_empty() {
        return Ok(PreparedJoinStep {
            left_update: left_spine
                .prepare_delta(&ExecBatch::empty(Arc::clone(left_spine.schema())))?,
            right_update: right_spine
                .prepare_delta(&ExecBatch::empty(Arc::clone(right_spine.schema())))?,
            out_delta: factory.empty_snapshot(Arc::clone(output_schema)),
        });
    }

    let expected = keys.bloom_types.as_deref();
    // Left side retains NULL-key rows under `JOIN_NULL_SENTINEL` so Left/Anti emit exact unmatched rows.
    let (staged_left_runs, staged_left_snap) =
        left_spine.stage_snapshot_with_keys(d_left, |eb| {
            encode_join_side_keys(
                eb,
                &keys.left_exprs,
                &keys.null_safe,
                &keys.left_cast_to_ts,
                expected,
                true,
            )
        })?;
    let (staged_right_runs, staged_right_snap) =
        right_spine.stage_snapshot_with_keys(d_right, |eb| {
            encode_join_side_keys(
                eb,
                &keys.right_exprs,
                &keys.null_safe,
                &keys.right_cast_to_ts,
                expected,
                false,
            )
        })?;

    let old_left_snap = left_spine.snapshot();
    let old_right_snap = right_spine.snapshot();
    let left_update = left_spine.prepare_from_staged_runs_inner(staged_left_runs, true)?;
    let right_update = right_spine.prepare_from_staged_runs_inner(staged_right_runs, true)?;
    let new_left_snap = left_update.snapshot();
    let new_right_snap = right_update.snapshot();

    let mut consolidator = factory.create_temp_consolidator(Arc::clone(output_schema));
    let right_schema = right_spine.schema();
    let emit_when_matched = mode.emit_when_matched();

    // For LeftOuter, emit exact inner bilinear pairs first.
    if mode == LeftTransitionMode::LeftOuter {
        emit_inner_join_probe(
            &staged_left_snap,
            &old_right_snap,
            true,
            keys,
            residual,
            output_schema,
            factory.target_batch_size,
            &factory.memory,
            &mut consolidator,
        )?;
        emit_inner_join_probe(
            &staged_right_snap,
            &new_left_snap,
            false,
            keys,
            residual,
            output_schema,
            factory.target_batch_size,
            &factory.memory,
            &mut consolidator,
        )?;
    }

    // Merge-walk distinct touched join-key prefixes across `staged_left_snap` and `staged_right_snap`.
    let cancelled = AtomicBool::new(false);
    let mut left_prefixes = DistinctPrefixIter::new(&staged_left_snap, keys, &cancelled)?;
    let mut right_prefixes = DistinctPrefixIter::new(&staged_right_snap, keys, &cancelled)?;
    let mut next_lp = left_prefixes.next_prefix()?;
    let mut next_rp = right_prefixes.next_prefix()?;

    while next_lp.is_some() || next_rp.is_some() {
        let (prefix, left_touched, right_touched) = match (&next_lp, &next_rp) {
            (Some(lp), Some(rp)) => match lp.cmp(rp) {
                Ordering::Less => (next_lp.take().unwrap(), true, false),
                Ordering::Greater => (next_rp.take().unwrap(), false, true),
                Ordering::Equal => {
                    next_rp.take();
                    (next_lp.take().unwrap(), true, true)
                }
            },
            (Some(_), None) => (next_lp.take().unwrap(), true, false),
            (None, Some(_)) => (next_rp.take().unwrap(), false, true),
            (None, None) => break,
        };
        if left_touched {
            next_lp = left_prefixes.next_prefix()?;
        }
        if right_touched {
            next_rp = right_prefixes.next_prefix()?;
        }

        // NULL-sentinel left rows NEVER match any right row (`matched == false` always).
        if !keys.is_empty() && prefix.as_slice() == [JOIN_NULL_SENTINEL] {
            if !emit_when_matched {
                emit_left_delta_exact_positive_change(
                    mode,
                    &staged_left_snap,
                    &old_left_snap,
                    &prefix,
                    false,
                    output_schema,
                    right_schema,
                    &mut consolidator,
                )?;
            }
            continue;
        }

        if residual.is_empty() {
            // Fast path: match status depends only on right-side total weight for `prefix`.
            let old_rm = sum_right_weight_under_prefix(&old_right_snap, &prefix, keys.is_empty())?;
            let new_rm = if right_touched {
                sum_right_weight_under_prefix(&new_right_snap, &prefix, keys.is_empty())?
            } else {
                old_rm
            };
            let old_matched = old_rm > 0;
            let new_matched = new_rm > 0;

            if old_matched == new_matched {
                if left_touched && new_matched == emit_when_matched {
                    emit_left_delta_exact_positive_change(
                        mode,
                        &staged_left_snap,
                        &old_left_snap,
                        &prefix,
                        keys.is_empty(),
                        output_schema,
                        right_schema,
                        &mut consolidator,
                    )?;
                }
            } else if new_matched == emit_when_matched {
                // Transitioned from not-emitting -> emitting: emit +w for all positive rows in new_left[prefix].
                emit_all_positive_left_under_prefix(
                    mode,
                    &new_left_snap,
                    &prefix,
                    keys.is_empty(),
                    1,
                    output_schema,
                    right_schema,
                    &mut consolidator,
                )?;
            } else {
                // Transitioned from emitting -> not-emitting: emit -w for all positive rows in old_left[prefix].
                emit_all_positive_left_under_prefix(
                    mode,
                    &old_left_snap,
                    &prefix,
                    keys.is_empty(),
                    -1,
                    output_schema,
                    right_schema,
                    &mut consolidator,
                )?;
            }
        } else {
            // General path with residual predicate.
            if !right_touched {
                // Only `staged_left[prefix]` rows changed; right state is unchanged (`old_right_snap`).
                let mut iter = if keys.is_empty() {
                    staged_left_snap.scan_all(&cancelled)?
                } else {
                    staged_left_snap.seek_prefix_iter(&prefix, &cancelled)?
                };
                while let Some((eb, enc)) = iter.next_batch()? {
                    let n = eb.num_rows();
                    if n == 0 {
                        continue;
                    }
                    let matched = compute_left_batch_residual_matches(
                        &eb.batch,
                        &old_right_snap,
                        &prefix,
                        keys.is_empty(),
                        residual,
                        joined_schema,
                        factory.target_batch_size,
                        &factory.memory,
                    )?;
                    let ws = eb.weights_slice();
                    let mut out_ws = Vec::with_capacity(n);
                    let mut any_non_zero = false;
                    for (row, &is_m) in matched.iter().enumerate() {
                        if is_m == emit_when_matched {
                            let dw = i128::from(ws.map_or(1i64, |s| s[row]));
                            let old_l = old_left_snap.get_exact_weight(enc.key_at(row))?;
                            let new_l = old_l.checked_add(dw).ok_or_else(|| {
                                Error::SqlExec("JOIN left weight overflow".into())
                            })?;
                            let delta_pos = new_l.max(0) - old_l.max(0);
                            if delta_pos != 0 {
                                any_non_zero = true;
                            }
                            out_ws.push(delta_pos);
                        } else {
                            out_ws.push(0);
                        }
                    }
                    if any_non_zero {
                        push_left_rows_delta(
                            mode,
                            &eb.batch,
                            &out_ws,
                            output_schema,
                            right_schema,
                            &mut consolidator,
                        )?;
                    }
                }
            } else {
                // Both old and new right sets may differ: retract old emitting rows, insert new emitting rows.
                for (sign, left_snap, right_snap) in [
                    (-1i128, &old_left_snap, &old_right_snap),
                    (1i128, &new_left_snap, &new_right_snap),
                ] {
                    if left_snap.is_physically_empty() {
                        continue;
                    }
                    let mut iter = if keys.is_empty() {
                        left_snap.scan_all(&cancelled)?
                    } else {
                        left_snap.seek_prefix_iter(&prefix, &cancelled)?
                    };
                    while let Some((eb, _)) = iter.next_batch()? {
                        let n = eb.num_rows();
                        if n == 0 {
                            continue;
                        }
                        let matched = compute_left_batch_residual_matches(
                            &eb.batch,
                            right_snap,
                            &prefix,
                            keys.is_empty(),
                            residual,
                            joined_schema,
                            factory.target_batch_size,
                            &factory.memory,
                        )?;
                        let ws = eb.weights_slice();
                        let mut out_ws = Vec::with_capacity(n);
                        let mut any_non_zero = false;
                        for (row, &is_m) in matched.iter().enumerate() {
                            let w = i128::from(ws.map_or(1i64, |s| s[row]));
                            if w > 0 && is_m == emit_when_matched {
                                any_non_zero = true;
                                out_ws.push(sign * w);
                            } else {
                                out_ws.push(0);
                            }
                        }
                        if any_non_zero {
                            push_left_rows_delta(
                                mode,
                                &eb.batch,
                                &out_ws,
                                output_schema,
                                right_schema,
                                &mut consolidator,
                            )?;
                        }
                    }
                }
            }
        }
    }

    let out_delta = consolidator.finish()?;
    Ok(PreparedJoinStep {
        left_update,
        right_update,
        out_delta,
    })
}

#[allow(clippy::too_many_arguments)]
fn emit_left_delta_exact_positive_change(
    mode: LeftTransitionMode,
    staged_left_snap: &SpineSnapshot,
    old_left_snap: &SpineSnapshot,
    prefix: &[u8],
    is_empty_keys: bool,
    output_schema: &SchemaRef,
    right_schema: &SchemaRef,
    consolidator: &mut DeltaConsolidator,
) -> Result<()> {
    let cancelled = AtomicBool::new(false);
    let mut iter = if is_empty_keys {
        staged_left_snap.scan_all(&cancelled)?
    } else {
        staged_left_snap.seek_prefix_iter(prefix, &cancelled)?
    };
    while let Some((eb, enc)) = iter.next_batch()? {
        let n = eb.num_rows();
        if n == 0 {
            continue;
        }
        let ws = eb.weights_slice();
        let mut out_ws = Vec::with_capacity(n);
        let mut any_non_zero = false;
        for row in 0..n {
            let dw = i128::from(ws.map_or(1i64, |s| s[row]));
            let old_l = old_left_snap.get_exact_weight(enc.key_at(row))?;
            let new_l = old_l
                .checked_add(dw)
                .ok_or_else(|| Error::SqlExec("JOIN left weight overflow".into()))?;
            let delta_pos = new_l.max(0) - old_l.max(0);
            if delta_pos != 0 {
                any_non_zero = true;
            }
            out_ws.push(delta_pos);
        }
        if any_non_zero {
            push_left_rows_delta(
                mode,
                &eb.batch,
                &out_ws,
                output_schema,
                right_schema,
                consolidator,
            )?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn emit_all_positive_left_under_prefix(
    mode: LeftTransitionMode,
    left_snap: &SpineSnapshot,
    prefix: &[u8],
    is_empty_keys: bool,
    sign: i128,
    output_schema: &SchemaRef,
    right_schema: &SchemaRef,
    consolidator: &mut DeltaConsolidator,
) -> Result<()> {
    if left_snap.is_physically_empty() {
        return Ok(());
    }
    let cancelled = AtomicBool::new(false);
    let mut iter = if is_empty_keys {
        left_snap.scan_all(&cancelled)?
    } else {
        left_snap.seek_prefix_iter(prefix, &cancelled)?
    };
    while let Some((eb, _)) = iter.next_batch()? {
        let n = eb.num_rows();
        if n == 0 {
            continue;
        }
        let ws = eb.weights_slice();
        let mut out_ws = Vec::with_capacity(n);
        let mut any_non_zero = false;
        for row in 0..n {
            let w = i128::from(ws.map_or(1i64, |s| s[row]));
            if w > 0 {
                any_non_zero = true;
                out_ws.push(sign * w);
            } else {
                out_ws.push(0);
            }
        }
        if any_non_zero {
            push_left_rows_delta(
                mode,
                &eb.batch,
                &out_ws,
                output_schema,
                right_schema,
                consolidator,
            )?;
        }
    }
    Ok(())
}

// ============================================================================
// SpineOuterJoinOp (`JoinKind::Left`)
// ============================================================================

pub struct SpineOuterJoinOp {
    keys: JoinKeySpec,
    residual: Vec<VecExpr>,
    output_schema: SchemaRef,
    left_spine: ColumnarSpine,
    right_spine: ColumnarSpine,
}

impl SpineOuterJoinOp {
    pub fn new(
        left_schema: SchemaRef,
        right_schema: SchemaRef,
        keys: JoinKeySpec,
        residual: Vec<VecExpr>,
        factory: &SpineFactory,
    ) -> Self {
        let output_schema = concat_schemas(&left_schema, &right_schema);
        let key_spec = keys.spine_key_spec();
        let left_spine = factory.create_spine(left_schema, key_spec.clone());
        let right_spine = factory.create_spine(right_schema, key_spec);
        Self {
            keys,
            residual,
            output_schema,
            left_spine,
            right_spine,
        }
    }

    pub fn prepare_step(
        &self,
        d_left: &SpineSnapshot,
        d_right: &SpineSnapshot,
        factory: &SpineFactory,
    ) -> Result<PreparedJoinStep> {
        prepare_match_transition_join(
            LeftTransitionMode::LeftOuter,
            &self.left_spine,
            &self.right_spine,
            &self.keys,
            &self.residual,
            &self.output_schema,
            &self.output_schema,
            d_left,
            d_right,
            factory,
        )
    }

    pub fn apply_prepared(
        &mut self,
        step: PreparedJoinStep,
    ) -> (SpineSnapshot, Vec<RetiredSpineResources>) {
        let mut retired = Vec::with_capacity(PreparedJoinStep::RETIRED_SPINE_COUNT);
        let out = self.apply_prepared_into(step, &mut retired);
        (out, retired)
    }

    /// [`Self::apply_prepared`] pushing retired owners into caller-provided storage with spare
    /// capacity for [`PreparedJoinStep::RETIRED_SPINE_COUNT`] entries (no Stage-3 allocation).
    pub fn apply_prepared_into(
        &mut self,
        step: PreparedJoinStep,
        retired: &mut Vec<RetiredSpineResources>,
    ) -> SpineSnapshot {
        retired.push(self.left_spine.apply_prepared(step.left_update));
        retired.push(self.right_spine.apply_prepared(step.right_update));
        step.out_delta
    }

    pub fn stats(&self) -> (SpineStats, SpineStats) {
        (self.left_spine.stats(), self.right_spine.stats())
    }

    pub fn flush_to_disk(&mut self, sync_data: bool) -> Result<()> {
        let _ = self.left_spine.flush_all_to_disk(sync_data)?;
        let _ = self.right_spine.flush_all_to_disk(sync_data)?;
        Ok(())
    }
}

// ============================================================================
// SpineSemiJoinOp (`JoinKind::Semi` / `JoinKind::Anti`)
// ============================================================================

pub struct SpineSemiJoinOp {
    kind: JoinKind,
    keys: JoinKeySpec,
    residual: Vec<VecExpr>,
    joined_schema: SchemaRef,
    output_schema: SchemaRef,
    left_spine: ColumnarSpine,
    right_spine: ColumnarSpine,
}

impl SpineSemiJoinOp {
    pub fn new(
        kind: JoinKind,
        left_schema: SchemaRef,
        right_schema: SchemaRef,
        keys: JoinKeySpec,
        residual: Vec<VecExpr>,
        factory: &SpineFactory,
    ) -> Result<Self> {
        if !matches!(kind, JoinKind::Semi | JoinKind::Anti) {
            return Err(Error::InvalidSchema(format!(
                "SpineSemiJoinOp only supports Semi/Anti, got {kind:?}"
            )));
        }
        let joined_schema = concat_schemas(&left_schema, &right_schema);
        let output_schema = Arc::clone(&left_schema);
        let key_spec = keys.spine_key_spec();
        let left_spine = factory.create_spine(left_schema, key_spec.clone());
        let right_spine = factory.create_spine(right_schema, key_spec);
        Ok(Self {
            kind,
            keys,
            residual,
            joined_schema,
            output_schema,
            left_spine,
            right_spine,
        })
    }

    pub fn kind(&self) -> JoinKind {
        self.kind
    }

    pub fn prepare_step(
        &self,
        d_left: &SpineSnapshot,
        d_right: &SpineSnapshot,
        factory: &SpineFactory,
    ) -> Result<PreparedJoinStep> {
        let mode = match self.kind {
            JoinKind::Semi => LeftTransitionMode::Semi,
            JoinKind::Anti => LeftTransitionMode::Anti,
            _ => unreachable!(),
        };
        prepare_match_transition_join(
            mode,
            &self.left_spine,
            &self.right_spine,
            &self.keys,
            &self.residual,
            &self.joined_schema,
            &self.output_schema,
            d_left,
            d_right,
            factory,
        )
    }

    pub fn apply_prepared(
        &mut self,
        step: PreparedJoinStep,
    ) -> (SpineSnapshot, Vec<RetiredSpineResources>) {
        let mut retired = Vec::with_capacity(PreparedJoinStep::RETIRED_SPINE_COUNT);
        let out = self.apply_prepared_into(step, &mut retired);
        (out, retired)
    }

    /// [`Self::apply_prepared`] pushing retired owners into caller-provided storage with spare
    /// capacity for [`PreparedJoinStep::RETIRED_SPINE_COUNT`] entries (no Stage-3 allocation).
    pub fn apply_prepared_into(
        &mut self,
        step: PreparedJoinStep,
        retired: &mut Vec<RetiredSpineResources>,
    ) -> SpineSnapshot {
        retired.push(self.left_spine.apply_prepared(step.left_update));
        retired.push(self.right_spine.apply_prepared(step.right_update));
        step.out_delta
    }

    pub fn stats(&self) -> (SpineStats, SpineStats) {
        (self.left_spine.stats(), self.right_spine.stats())
    }

    pub fn flush_to_disk(&mut self, sync_data: bool) -> Result<()> {
        let _ = self.left_spine.flush_all_to_disk(sync_data)?;
        let _ = self.right_spine.flush_all_to_disk(sync_data)?;
        Ok(())
    }
}
