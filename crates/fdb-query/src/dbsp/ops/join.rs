//! Out-of-core spine-backed incremental join operators:
//! - [`SpineBilinearJoinOp`] (`JoinKind::Inner`, `JoinKind::Cross`)
//! - [`SpineOuterJoinOp`] (`JoinKind::Left`)
//! - [`SpineSemiJoinOp`] (`JoinKind::Semi`, `JoinKind::Anti`)
//!
//! All join operators share canonical join-key encoding with OLAP `HashJoin`
//! ([`crate::exec::join_core::encode_join_key_value`]), persist prefix Bloom policies via
//! [`BloomKeyExtractor::JoinPrefix`], stream in bounded batches through [`ColumnarSpine`] /
//! [`SpineSnapshot`], and stage all spine updates before WAL publication.

use std::cmp::Ordering;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use arrow_array::builder::BinaryViewBuilder;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, UInt32Array, new_null_array};
use arrow_schema::{DataType as ArrowDataType, Field, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use arrow_select::take::take_record_batch;

use crate::dbsp::ops::{DeltaConsolidator, SlotRole, SpineFactory, StateSlots, take_rows_compact};
use crate::dbsp::retire::RetireSlots;
use crate::error::{Error, Result};
use crate::exec::batch::{ExecBatch, compact_owned_byte_view_record_batch, zero_col_record_batch};
use crate::exec::block::EncodedKeys;
use crate::exec::join_core::conjuncts;
use crate::exec::keys::{EncodedKeyRange, JoinLayout};
use crate::exec::spill::run_file::spill_gather_row_bytes;
use crate::exec::spill::spine::SpineRangeCursor;
use crate::exec::spill::{
    BloomKeyExtractor, ColumnarSpine, JOIN_NULL_SENTINEL, MemoryManager, MemoryReservation,
    OwnedEncodedKeys, PreparedSpineUpdate, ReservationKind, RetiredSpineResources, SortKeyDir,
    SpineKeySpec, SpineRunStager, SpineScanIter, SpineSnapshot, SpineStats, SpineWeightProbe,
    added_batch_memory_bytes, record_batch_memory_bytes,
};
use crate::exec::vec_expr::{ColumnarValue, VecExpr};
use crate::index::key::{
    TAG_NON_NULL, encode_ordered_bytes, encode_row_key_columns, prefix_successor,
};
use crate::sql::binder::JoinKind;

use super::temporal::TemporalSpec;
use crate::exec::pipeline::join::{
    BandBounds, TemporalJoinMode, compute_band_forward_ranges, compute_band_reverse_ranges,
};
use crate::types::DataType;

/// Pre-resolved equi-join key specification for one side of a join.
#[derive(Debug, Clone)]
pub struct JoinKeySpec {
    pub left_exprs: Vec<VecExpr>,
    pub right_exprs: Vec<VecExpr>,
    pub null_safe: Vec<bool>,
    /// Canonical Bloom key types (`None` if dynamic/untyped -> fall back to `BloomKeyExtractor::FullKey`).
    pub bloom_types: Option<Vec<DataType>>,
}

impl JoinKeySpec {
    pub fn empty() -> Self {
        Self {
            left_exprs: Vec::new(),
            right_exprs: Vec::new(),
            null_safe: Vec::new(),
            bloom_types: None,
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
        if tag == 0x00 {
            continue;
        }
        pos = scan_dynamic_join_non_null(full_key, pos, tag)?;
    }
    Ok(&full_key[..pos])
}

fn scan_dynamic_join_non_null(full_key: &[u8], mut pos: usize, tag: u8) -> Result<usize> {
    match tag {
        0x10..=0x12 => {
            if pos.checked_add(8).is_none_or(|end| end > full_key.len()) {
                return Err(Error::InvalidSchema(
                    "truncated numeric join key component".into(),
                ));
            }
            Ok(pos + 8)
        }
        0x20 => {
            let mut slice = full_key
                .get(pos..)
                .ok_or_else(|| Error::InvalidSchema("missing dynamic key type".into()))?;
            let before = slice.len();
            let ty = DataType::decode(&mut slice)?;
            pos += before - slice.len();
            if full_key.get(pos) != Some(&TAG_NON_NULL) {
                return Err(Error::InvalidSchema(
                    "invalid dynamic join component".into(),
                ));
            }
            crate::exec::spill::run_file::scan_ordered_payload(full_key, pos + 1, ty, true)
        }
        0x21 => {
            let depth = *full_key
                .get(pos)
                .ok_or_else(|| Error::InvalidSchema("missing dynamic list depth".into()))?;
            if depth == 0 || depth > crate::types::MAX_LIST_DEPTH {
                return Err(Error::InvalidSchema(format!(
                    "invalid dynamic list depth {depth}"
                )));
            }
            pos += 1;
            loop {
                let etag = *full_key
                    .get(pos)
                    .ok_or_else(|| Error::InvalidSchema("unterminated dynamic list key".into()))?;
                pos += 1;
                match etag {
                    0x00 => return Ok(pos),
                    0x01 => {}
                    other => {
                        pos = scan_dynamic_join_non_null(full_key, pos, other)?;
                    }
                }
            }
        }
        other => Err(Error::InvalidSchema(format!(
            "invalid join key tag 0x{other:02x}"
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
    expected_types: Option<&[DataType]>,
    keep_null_sentinel: bool,
) -> Result<Option<(ExecBatch, EncodedKeys)>> {
    let layout = JoinLayout::spine(key_exprs.len(), null_safe, expected_types)?;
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
        let matches = layout.encode(&evaled, row, &mut prefix_buf, None)?;
        if !matches {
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
    let chain;
    let pred = match residual {
        [] => return Ok(None),
        [one] => one,
        many => {
            chain = conjuncts(many.to_vec()).unwrap();
            &chain
        }
    };
    let mask = pred.eval_bool_mask(batch, &[])?;
    Ok(Some(
        mask.values().set_indices().map(|i| i as u32).collect(),
    ))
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

fn build_right_null_padded_batch(
    output: &SchemaRef,
    right: &RecordBatch,
    left: &SchemaRef,
) -> Result<RecordBatch> {
    if output.fields().is_empty() {
        return zero_col_record_batch(Arc::clone(output), right.num_rows());
    }
    let mut cols = left
        .fields()
        .iter()
        .map(|f| new_null_array(f.data_type(), right.num_rows()))
        .collect::<Vec<_>>();
    cols.extend_from_slice(right.columns());
    Ok(RecordBatch::try_new(Arc::clone(output), cols)?)
}

/// Stream a tiled inner/cross join of `probe_snap` against `build_snap` into `consolidator`.
///
/// Rows whose prefix equals `[JOIN_NULL_SENTINEL]` are skipped automatically.
#[allow(clippy::too_many_arguments)]
fn emit_bilinear(
    dl: &SpineSnapshot,
    old_r: &SpineSnapshot,
    dr: &SpineSnapshot,
    new_l: &SpineSnapshot,
    keys: &JoinKeySpec,
    band: Option<&BandBounds>,
    residual: &[VecExpr],
    schema: &SchemaRef,
    factory: &SpineFactory,
    out: &mut DeltaConsolidator,
) -> Result<()> {
    // When both inputs change a transient pair may appear with opposite
    // signs. Consolidate complete joined rows, before any lossy projection.
    let defer = !dl.is_physically_empty() && !dr.is_physically_empty() && !residual.is_empty();
    let mut pending = defer.then(|| factory.create_temp_consolidator(Arc::clone(schema)));
    let target = pending.as_mut().unwrap_or(out);
    let early = if defer { &[][..] } else { residual };
    emit_inner_join_probe(
        dl,
        old_r,
        true,
        keys,
        band,
        early,
        schema,
        factory.target_batch_size,
        &factory.memory,
        target,
        factory.cancelled(),
    )?;
    emit_inner_join_probe(
        dr,
        new_l,
        false,
        keys,
        band,
        early,
        schema,
        factory.target_batch_size,
        &factory.memory,
        target,
        factory.cancelled(),
    )?;
    if let Some(pending) = pending {
        let cancelled = factory.cancelled();
        let pred = conjuncts(residual.to_vec()).unwrap();
        let snap = pending.finish_candidates(&pred)?;
        let mut iter = snap.scan_all(cancelled)?;
        while let Some(eb) = iter.next_payload_batch()? {
            crate::dbsp::circuit::filter_into(&eb, &pred, &factory.op_context(cancelled), out)?;
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn emit_inner_join_probe(
    probe_snap: &SpineSnapshot,
    build_snap: &SpineSnapshot,
    probe_is_left: bool,
    keys: &JoinKeySpec,
    band: Option<&BandBounds>,
    residual: &[VecExpr],
    output_schema: &SchemaRef,
    target_batch_size: usize,
    memory: &Arc<MemoryManager>,
    consolidator: &mut DeltaConsolidator,
    cancelled: &AtomicBool,
) -> Result<()> {
    if probe_snap.is_physically_empty() || build_snap.is_physically_empty() {
        return Ok(());
    }
    let mut probe_iter = probe_snap.scan_all(cancelled)?;
    let tile_limit = target_batch_size.max(1);
    let tile_byte_cap = (memory.limit_bytes() / 16)
        .clamp(16 * 1024, 256 * 1024)
        .min((memory.limit_bytes() / 4).max(1));

    // Candidate buffers are admitted before they are allocated (`F-006`).
    let (_cand_res, cand_cap) = admit_candidate_capacity(
        memory,
        2 * size_of::<u32>() + size_of::<i128>(),
        tile_limit.min(4096),
    )?;
    let mut tile = JoinTile {
        max_pairs: tile_limit.min(cand_cap.max(1)),
        max_bytes: tile_byte_cap,
        probe_is_left,
        residual,
        output_schema,
        memory,
        found: Vec::new(),
        found_rows: 0,
        found_bytes: 0,
        probe_idx: Vec::with_capacity(cand_cap),
        build_idx: Vec::with_capacity(cand_cap),
        weights: Vec::with_capacity(cand_cap),
        est_bytes: 0,
    };
    let mut lookups = Lookups::new(build_snap, target_batch_size, memory, cancelled);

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
            while band.is_none() && group_end < pn {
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

            let ranges = if let Some(band) = band {
                let ts = crate::exec::keys::decode_ordered_timestamp_at(
                    pkeys.key_at(group_start),
                    prefix.len(),
                    true,
                )?;
                let bounds = if probe_is_left {
                    compute_band_forward_ranges
                } else {
                    compute_band_reverse_ranges
                };
                bounds(prefix, ts, band, keys.bloom_types.is_some())
            } else {
                Vec::new()
            };
            for range in ranges
                .iter()
                .map(Some)
                .chain(band.is_none().then_some(None))
            {
                match range {
                    Some(range) => lookups.seek_range(range)?,
                    None => lookups.seek_prefix(prefix)?,
                }
                while let Some(bb) = lookups.next_payload_batch()? {
                    let rows = group_start..group_end;
                    tile.add(&pb.batch, pws, rows, &probe_row_bytes, bb, consolidator)?;
                }
            }
            group_start = group_end;
        }
        // The pairs name rows of this batch.
        tile.flush(&pb.batch, consolidator)?;
    }
    Ok(())
}

/// Looks up the rows of many keys in a snapshot, usually in the order of the keys.
///
/// The first lookup opens only the runs that can have its key. If more follow, one cursor stays open
/// for them and keeps the blocks that it has read: opening all runs and reading a block for each
/// key would take most of the time of a commit that changes many rows.
struct Lookups<'a> {
    snap: &'a SpineSnapshot,
    batch_size: usize,
    memory: &'a MemoryManager,
    cancelled: &'a AtomicBool,
    /// Rows of the first lookup.
    first: Option<SpineScanIter<'a>>,
    used: bool,
    cursor: Option<SpineRangeCursor>,
}

impl<'a> Lookups<'a> {
    fn new(
        snap: &'a SpineSnapshot,
        batch_size: usize,
        memory: &'a MemoryManager,
        cancelled: &'a AtomicBool,
    ) -> Self {
        Self {
            snap,
            batch_size,
            memory,
            cancelled,
            first: None,
            used: false,
            cursor: None,
        }
    }

    /// Go to the rows whose key starts with `prefix`. An empty prefix finds all rows.
    fn seek_prefix(&mut self, prefix: &[u8]) -> Result<()> {
        self.first = None;
        if prefix.is_empty() {
            self.first = Some(self.snap.scan_all(self.cancelled)?);
            return Ok(());
        }
        if !std::mem::replace(&mut self.used, true) {
            self.first = Some(self.snap.seek_prefix_iter(prefix, self.cancelled)?);
            return Ok(());
        }
        let end = prefix_successor(prefix);
        self.seek(prefix, end.as_deref(), Some(prefix))
    }

    fn seek_range(&mut self, range: &EncodedKeyRange) -> Result<()> {
        self.first = None;
        let (end, bloom) = (range.hi.as_deref(), range.bloom_prefix.as_deref());
        if !std::mem::replace(&mut self.used, true) {
            let found =
                (self.snap).seek_range_iter_with_bloom(&range.lo, end, bloom, self.cancelled)?;
            self.first = Some(found);
            return Ok(());
        }
        self.seek(&range.lo, end, bloom)
    }

    fn seek(&mut self, start: &[u8], end: Option<&[u8]>, bloom: Option<&[u8]>) -> Result<()> {
        let cursor = match &mut self.cursor {
            Some(cursor) => cursor,
            None => (self.cursor).insert(self.snap.reusable_range_cursor(self.batch_size)?),
        };
        cursor.seek_range(start, end, bloom, self.cancelled)
    }

    fn next_payload_batch(&mut self) -> Result<Option<ExecBatch>> {
        let found = match (&mut self.first, &mut self.cursor) {
            (Some(first), _) => first.next_payload_batch()?,
            (None, Some(cursor)) => cursor.next_payload_batch(self.cancelled)?,
            (None, None) => None,
        };
        if found.is_none() {
            self.end();
        }
        Ok(found)
    }

    fn next_batch(&mut self) -> Result<Option<(ExecBatch, OwnedEncodedKeys)>> {
        let found = match (&mut self.first, &mut self.cursor) {
            (Some(first), _) => first.next_batch()?,
            (None, Some(cursor)) => cursor.next_batch(self.cancelled)?,
            (None, None) => None,
        };
        if found.is_none() {
            self.end();
        }
        Ok(found)
    }

    /// Give up the rest of the rows.
    fn finish(&mut self) -> Result<()> {
        if let (None, Some(cursor)) = (&self.first, &mut self.cursor) {
            cursor.seek_range(&[], Some(&[]), None, self.cancelled)?;
        }
        self.end();
        Ok(())
    }

    fn end(&mut self) {
        self.first = None;
        if is_short(self.memory) {
            self.cursor = None;
            self.used = false;
        }
    }
}

/// Whether so little memory is free that joins keep nothing between two lookups.
fn is_short(memory: &MemoryManager) -> bool {
    memory.available_bytes() < memory.limit_bytes() / 2
}

/// Pairs of rows that a join has found and not passed on yet. Each lookup finds few rows, and passing
/// on a batch for each of them would cost more than finding them.
struct JoinTile<'a> {
    max_pairs: usize,
    max_bytes: usize,
    probe_is_left: bool,
    residual: &'a [VecExpr],
    output_schema: &'a SchemaRef,
    memory: &'a Arc<MemoryManager>,
    /// What the lookups have returned, with the position of the first pair of each. `build_idx`
    /// counts their rows one after the other.
    found: Vec<(ExecBatch, usize)>,
    found_rows: usize,
    found_bytes: usize,
    probe_idx: Vec<u32>,
    build_idx: Vec<u32>,
    weights: Vec<i128>,
    est_bytes: usize,
}

impl JoinTile<'_> {
    /// Add all pairs of `probe_rows` with the rows of `found`.
    fn add(
        &mut self,
        probe: &RecordBatch,
        probe_weights: Option<&[i64]>,
        probe_rows: std::ops::Range<usize>,
        probe_row_bytes: &[usize],
        found: ExecBatch,
        out: &mut DeltaConsolidator,
    ) -> Result<()> {
        let rows = found.num_rows();
        if rows == 0 {
            return Ok(());
        }
        let row_bytes: Vec<usize> = (0..rows)
            .map(|r| spill_gather_row_bytes(&found.batch, r).max(8))
            .collect();
        // A small batch takes more memory than its rows.
        let bytes = row_bytes.iter().sum::<usize>() + 256 + 128 * found.batch.num_columns();
        // Rows of several lookups are only copied together while they are few.
        let is_full = self.found_bytes.saturating_add(bytes) > self.max_bytes / 2
            || self.found_rows.saturating_add(rows) > self.max_pairs;
        if is_full {
            self.flush(probe, out)?;
        }
        let mut first_row = self.found_rows;
        self.found.push((found.clone(), self.weights.len()));
        self.found_rows += rows;
        self.found_bytes = self.found_bytes.saturating_add(bytes);
        let weights = found.weights_slice();
        for p_row in probe_rows {
            let pw = i128::from(probe_weights.map_or(1i64, |s| s[p_row]));
            if pw == 0 {
                continue;
            }
            for (b_row, &b_bytes) in row_bytes.iter().enumerate() {
                let bw = i128::from(weights.map_or(1i64, |s| s[b_row]));
                if bw == 0 {
                    continue;
                }
                let weight = pw
                    .checked_mul(bw)
                    .ok_or_else(|| Error::SqlExec("JOIN weight overflow".into()))?;
                let pair_bytes = probe_row_bytes[p_row]
                    .saturating_add(b_bytes)
                    .saturating_add(24);
                let is_full = self.weights.len() >= self.max_pairs
                    || self.est_bytes.saturating_add(pair_bytes) > self.max_bytes;
                if is_full && !self.weights.is_empty() {
                    self.flush(probe, out)?;
                    first_row = 0;
                    self.found.push((found.clone(), 0));
                    self.found_rows = rows;
                    self.found_bytes = bytes;
                }
                self.probe_idx.push(p_row as u32);
                self.build_idx.push((first_row + b_row) as u32);
                self.weights.push(weight);
                self.est_bytes = self.est_bytes.saturating_add(pair_bytes);
            }
        }
        if is_short(self.memory) {
            self.flush(probe, out)?;
        }
        Ok(())
    }

    fn flush(&mut self, probe: &RecordBatch, out: &mut DeltaConsolidator) -> Result<()> {
        let result = self.pass_on(probe, out);
        self.found.clear();
        self.found_rows = 0;
        self.found_bytes = 0;
        self.probe_idx.clear();
        self.build_idx.clear();
        self.weights.clear();
        self.est_bytes = 0;
        result
    }

    fn pass_on(&mut self, probe: &RecordBatch, out: &mut DeltaConsolidator) -> Result<()> {
        if self.weights.is_empty() {
            return Ok(());
        }
        if let [(found, _)] = self.found.as_slice() {
            return self.pass_on_pairs(probe, &found.batch, 0..self.weights.len(), out);
        }
        if let Some((all, _charge)) = self.found_together()? {
            return self.pass_on_pairs(probe, &all, 0..self.weights.len(), out);
        }
        // Without memory for the copy, each lookup is passed on alone.
        let mut first_row = 0;
        for at in 0..self.found.len() {
            let (found, start) = self.found[at].clone();
            let end = (self.found.get(at + 1)).map_or(self.weights.len(), |next| next.1);
            for row in &mut self.build_idx[start..end] {
                *row -= first_row;
            }
            self.pass_on_pairs(probe, &found.batch, start..end, out)?;
            first_row += found.num_rows() as u32;
        }
        Ok(())
    }

    /// The rows of all lookups in one batch, or `None` if there is no memory for the copy.
    fn found_together(&self) -> Result<Option<(RecordBatch, MemoryReservation)>> {
        let mut charge =
            (self.memory).reserve_with_kind("dbsp_join_found", ReservationKind::Spine, None);
        match charge.try_grow(self.found_bytes) {
            Ok(_) => {}
            Err(Error::MemoryLimitExceeded { .. }) => return Ok(None),
            Err(error) => return Err(error),
        }
        let batches = self.found.iter().map(|(found, _)| &found.batch);
        let all = concat_batches(&self.found[0].0.batch.schema(), batches)?;
        // Long texts are still those of the lookups.
        let found = self.found.iter().map(|(found, _)| &found.batch);
        match charge.resize(added_batch_memory_bytes(&all, found)) {
            Ok(_) => Ok(Some((all, charge))),
            Err(Error::MemoryLimitExceeded { .. }) => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn pass_on_pairs(
        &self,
        probe: &RecordBatch,
        build: &RecordBatch,
        pairs: std::ops::Range<usize>,
        out: &mut DeltaConsolidator,
    ) -> Result<()> {
        if pairs.is_empty() {
            return Ok(());
        }
        let probe_idx = &self.probe_idx[pairs.clone()];
        let build_idx = &self.build_idx[pairs.clone()];
        let (left, right, left_idx, right_idx) = if self.probe_is_left {
            (probe, build, probe_idx, build_idx)
        } else {
            (build, probe, build_idx, probe_idx)
        };
        flush_join_tile(
            self.output_schema,
            left,
            right,
            left_idx,
            right_idx,
            &self.weights[pairs.clone()],
            match pairs.len() == self.weights.len() {
                true => self.est_bytes,
                false => joined_pair_bytes(left, right, left_idx, right_idx),
            },
            self.residual,
            self.memory,
            out,
        )
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn flush_join_tile(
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
    match tile_res.try_grow(est_bytes.max(64)) {
        Ok(_) => {}
        Err(Error::MemoryLimitExceeded { .. }) if left_idx.len() > 1 => {
            drop(tile_res);
            // Each half is sized from its own rows (`F-006`).
            let mid = left_idx.len() / 2;
            for (l, r, w) in [
                (&left_idx[..mid], &right_idx[..mid], &weights[..mid]),
                (&left_idx[mid..], &right_idx[mid..], &weights[mid..]),
            ] {
                flush_join_tile(
                    output_schema,
                    left_rb,
                    right_rb,
                    l,
                    r,
                    w,
                    joined_pair_bytes(left_rb, right_rb, l, r),
                    residual,
                    memory,
                    consolidator,
                )?;
            }
            return Ok(());
        }
        // A refused single pair fails before anything is gathered.
        Err(err) => return Err(err),
    }
    let joined = build_joined_batch(output_schema, left_rb, right_rb, left_idx, right_idx)?;
    tile_res.resize(record_batch_memory_bytes(&joined))?;
    let res = match eval_residual_mask(&joined, residual)? {
        None => consolidator.push_wide_weighted_batch(joined, weights),
        Some(keep) if keep.is_empty() => Ok(()),
        Some(keep) => {
            // Admit the surviving rows while the joined tile is still alive.
            let keep_bytes = keep.iter().fold(0usize, |total, &row| {
                total
                    .saturating_add(spill_gather_row_bytes(&joined, row as usize))
                    .saturating_add(size_of::<i128>())
            });
            tile_res.try_grow(keep_bytes)?;
            let filtered_rb = take_rows_compact(output_schema, &joined, &keep)?;
            drop(joined);
            tile_res.resize(record_batch_memory_bytes(&filtered_rb))?;
            let filtered_ws: Vec<i128> = keep.iter().map(|&i| weights[i as usize]).collect();
            consolidator.push_wide_weighted_batch(filtered_rb, &filtered_ws)
        }
    };
    drop(tile_res);
    res
}

/// Admit candidate buffer capacity for up to `want` entries of `entry_bytes`, halving on
/// refusal. A refused single entry is an error.
pub(crate) fn admit_candidate_capacity(
    memory: &Arc<MemoryManager>,
    entry_bytes: usize,
    want: usize,
) -> Result<(crate::exec::spill::MemoryReservation, usize)> {
    let mut res = memory.reserve_with_kind("dbsp_join_candidates", ReservationKind::Spine, None);
    let mut cap = want.max(1);
    loop {
        match res.try_grow(cap.saturating_mul(entry_bytes)) {
            Ok(_) => return Ok((res, cap)),
            Err(Error::MemoryLimitExceeded { .. }) if cap > 1 => cap /= 2,
            Err(err) => return Err(err),
        }
    }
}

/// Gathered bytes of the joined pairs, using the same per-row sizes as the tile builders.
fn joined_pair_bytes(
    left_rb: &RecordBatch,
    right_rb: &RecordBatch,
    left_idx: &[u32],
    right_idx: &[u32],
) -> usize {
    left_idx
        .iter()
        .zip(right_idx)
        .fold(0usize, |total, (&l, &r)| {
            total
                .saturating_add(spill_gather_row_bytes(left_rb, l as usize).max(8))
                .saturating_add(spill_gather_row_bytes(right_rb, r as usize).max(8))
                .saturating_add(24)
        })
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

/// Schema for the per-join-prefix right match-count spine used by residual-free
/// `Left`, `Semi`, and `Anti` joins (`F-022`).
pub(super) fn right_count_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "join_prefix",
        ArrowDataType::BinaryView,
        false,
    )]))
}

/// Encode a canonical join-key prefix into the exact `SpineKeySpec::FullRow` key of
/// `right_count_schema()` (`TAG_NON_NULL || encode_ordered_bytes(prefix)`).
#[inline]
fn encode_right_count_key(prefix: &[u8], out: &mut Vec<u8>) {
    out.clear();
    out.push(TAG_NON_NULL);
    encode_ordered_bytes(prefix, out);
}

/// Stage `O(|ΔR|)` per-prefix right-weight deltas into `rc_spine` from `staged_right_snap`
/// (which is already sorted by join-key prefix), using `validate_final_i64 = false` so split
/// pieces represent arbitrary `i128` net match counts across any prefix cardinality.
pub(super) fn prepare_right_count_update(
    rc_spine: &ColumnarSpine,
    staged_right_snap: &SpineSnapshot,
    keys: &JoinKeySpec,
    target_batch_size: usize,
    cancelled: &AtomicBool,
) -> Result<PreparedSpineUpdate> {
    if staged_right_snap.is_physically_empty() {
        return rc_spine.prepare_delta(&ExecBatch::empty(Arc::clone(rc_spine.schema())));
    }
    let mut iter = staged_right_snap.scan_all(cancelled)?;
    let mut stager = rc_spine.run_stager();
    let mut builder = BinaryViewBuilder::new();
    let mut weights: Vec<i64> = Vec::new();
    let mut cur_prefix: Option<Vec<u8>> = None;
    let mut cur_sum: i128 = 0;

    let flush_batch = |builder: &mut BinaryViewBuilder,
                       weights: &mut Vec<i64>,
                       stager: &mut SpineRunStager<'_>|
     -> Result<()> {
        if weights.is_empty() {
            return Ok(());
        }
        let arr = builder.finish();
        let ws = std::mem::take(weights);
        let rb = RecordBatch::try_new(Arc::clone(rc_spine.schema()), vec![Arc::new(arr)])?;
        let eb = ExecBatch::with_weights(rb, Int64Array::from(ws))?;
        let enc_keys = rc_spine.key_spec().encode_keys(&eb.batch)?;
        stager.push(&eb, &enc_keys)
    };

    let push_prefix_sum = |prefix: &[u8],
                           mut rem: i128,
                           builder: &mut BinaryViewBuilder,
                           weights: &mut Vec<i64>,
                           stager: &mut SpineRunStager<'_>|
     -> Result<()> {
        while rem != 0 {
            let piece = if rem > i128::from(i64::MAX) {
                i64::MAX
            } else if rem < i128::from(i64::MIN) {
                i64::MIN
            } else {
                rem as i64
            };
            rem -= i128::from(piece);
            builder.append_value(prefix);
            weights.push(piece);
            if weights.len() >= target_batch_size {
                flush_batch(builder, weights, stager)?;
            }
        }
        Ok(())
    };

    while let Some((eb, enc)) = iter.next_batch()? {
        let n = eb.num_rows();
        if n == 0 {
            continue;
        }
        let ws = eb.weights_slice();
        for row in 0..n {
            let w = i128::from(ws.map_or(1i64, |s| s[row]));
            if w == 0 {
                continue;
            }
            let prefix = keys.extract_prefix(enc.key_at(row))?;
            if !keys.is_empty() && prefix == [JOIN_NULL_SENTINEL] {
                continue;
            }
            if cur_prefix.as_deref() == Some(prefix) {
                cur_sum = cur_sum
                    .checked_add(w)
                    .ok_or_else(|| Error::SqlExec("JOIN right match count overflow".into()))?;
            } else {
                if let Some(prev) = cur_prefix.take()
                    && cur_sum != 0
                {
                    push_prefix_sum(&prev, cur_sum, &mut builder, &mut weights, &mut stager)?;
                }
                cur_prefix = Some(prefix.to_vec());
                cur_sum = w;
            }
        }
    }
    if let Some(prev) = cur_prefix.take()
        && cur_sum != 0
    {
        push_prefix_sum(&prev, cur_sum, &mut builder, &mut weights, &mut stager)?;
    }
    flush_batch(&mut builder, &mut weights, &mut stager)?;
    drop(iter);

    rc_spine.prepare_from_staged_runs_inner(stager.finish()?, false)
}

#[allow(clippy::too_many_arguments)]
fn eval_residual_tile_matches(
    reverse: bool,
    joined_schema: &SchemaRef,
    left_rb: &RecordBatch,
    right_rb: &RecordBatch,
    l_idx: &[u32],
    r_idx: &[u32],
    est_bytes: usize,
    residual: &[VecExpr],
    memory: &Arc<MemoryManager>,
    cancelled: &AtomicBool,
    matched: &mut [bool],
    remaining: &mut usize,
) -> Result<()> {
    if cancelled.load(std::sync::atomic::Ordering::Relaxed) {
        return Err(Error::Cancelled);
    }
    let mut tile_res = memory.reserve_with_kind("dbsp_join_res_tile", ReservationKind::Spine, None);
    match tile_res.try_grow(est_bytes.max(64)) {
        Ok(_) => {}
        Err(Error::MemoryLimitExceeded { .. }) if l_idx.len() > 1 => {
            drop(tile_res);
            // Each half is sized from its own rows (`F-006`).
            let mid = l_idx.len() / 2;
            for (l, r) in [
                (&l_idx[..mid], &r_idx[..mid]),
                (&l_idx[mid..], &r_idx[mid..]),
            ] {
                if *remaining == 0 {
                    break;
                }
                eval_residual_tile_matches(
                    reverse,
                    joined_schema,
                    left_rb,
                    right_rb,
                    l,
                    r,
                    joined_pair_bytes(left_rb, right_rb, l, r),
                    residual,
                    memory,
                    cancelled,
                    matched,
                    remaining,
                )?;
            }
            return Ok(());
        }
        // A refused single pair fails before anything is gathered.
        Err(err) => return Err(err),
    }
    let joined = if reverse {
        build_joined_batch(joined_schema, right_rb, left_rb, r_idx, l_idx)?
    } else {
        build_joined_batch(joined_schema, left_rb, right_rb, l_idx, r_idx)?
    };
    tile_res.resize(record_batch_memory_bytes(&joined))?;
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
    reverse: bool,
    left_rb: &RecordBatch,
    right: &mut Lookups<'_>,
    prefix: &[u8],
    residual: &[VecExpr],
    joined_schema: &SchemaRef,
    target_batch_size: usize,
    memory: &Arc<MemoryManager>,
    cancelled: &AtomicBool,
) -> Result<Vec<bool>> {
    let ln = left_rb.num_rows();
    let mut matched = vec![false; ln];
    if ln == 0 || right.snap.is_physically_empty() {
        return Ok(matched);
    }
    let mut remaining = ln;
    right.seek_prefix(prefix)?;
    let tile_limit = target_batch_size.max(1);
    let tile_byte_cap = (memory.limit_bytes() / 16)
        .clamp(16 * 1024, 256 * 1024)
        .min((memory.limit_bytes() / 4).max(1));
    let left_row_bytes: Vec<usize> = (0..ln)
        .map(|r| spill_gather_row_bytes(left_rb, r).max(8))
        .collect();
    // Candidate buffers are admitted before they are allocated (`F-006`).
    let (_cand_res, cand_cap) =
        admit_candidate_capacity(memory, 2 * size_of::<u32>(), tile_limit.min(4096))?;
    let tile_limit = tile_limit.min(cand_cap.max(1));
    let mut l_idx_buf: Vec<u32> = Vec::with_capacity(cand_cap);
    let mut r_idx_buf: Vec<u32> = Vec::with_capacity(cand_cap);
    let mut tile_est_bytes = 0usize;

    while remaining > 0
        && let Some(rb) = right.next_payload_batch()?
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
                        reverse,
                        joined_schema,
                        left_rb,
                        &rb.batch,
                        &l_idx_buf,
                        &r_idx_buf,
                        tile_est_bytes,
                        residual,
                        memory,
                        cancelled,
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
                        reverse,
                        joined_schema,
                        left_rb,
                        &rb.batch,
                        &l_idx_buf,
                        &r_idx_buf,
                        tile_est_bytes,
                        residual,
                        memory,
                        cancelled,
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
                reverse,
                joined_schema,
                left_rb,
                &rb.batch,
                &l_idx_buf,
                &r_idx_buf,
                tile_est_bytes,
                residual,
                memory,
                cancelled,
                &mut matched,
                &mut remaining,
            )?;
            l_idx_buf.clear();
            r_idx_buf.clear();
            tile_est_bytes = 0;
        }
    }
    right.finish()?;
    Ok(matched)
}

// ============================================================================
// SpineBilinearJoinOp (Inner & Cross)
// ============================================================================

pub struct PreparedJoinStep {
    left_update: PreparedSpineUpdate,
    right_update: PreparedSpineUpdate,
    right_count_update: Option<PreparedSpineUpdate>,
    left_count_update: Option<PreparedSpineUpdate>,
    out_delta: SpineSnapshot,
}

impl PreparedJoinStep {
    /// Maximum retired spine owners pushed by any join operator's `apply_prepared_into`
    /// (`left_spine`, `right_spine`, and optional count spines).
    pub const RETIRED_SPINE_COUNT: usize = 4;

    #[inline]
    pub fn out_delta(&self) -> &SpineSnapshot {
        &self.out_delta
    }

    #[inline]
    pub fn added_compactions(&self) -> u64 {
        self.left_update
            .added_compactions()
            .saturating_add(self.right_update.added_compactions())
            .saturating_add(
                self.left_count_update
                    .as_ref()
                    .map_or(0, PreparedSpineUpdate::added_compactions),
            )
            .saturating_add(
                self.right_count_update
                    .as_ref()
                    .map_or(0, PreparedSpineUpdate::added_compactions),
            )
    }
}

pub struct SpineBilinearJoinOp {
    pub(crate) temporal: Option<Box<TemporalSpec>>,
    kind: JoinKind,
    pub(crate) keys: JoinKeySpec,
    residual: Vec<VecExpr>,
    output_schema: SchemaRef,
    left_spine: ColumnarSpine,
    right_spine: ColumnarSpine,
}

impl StateSlots for SpineBilinearJoinOp {
    fn slots(&self) -> Vec<(SlotRole, Option<u32>, &ColumnarSpine)> {
        vec![
            (SlotRole::JoinLeft, None, &self.left_spine),
            (SlotRole::JoinRight, None, &self.right_spine),
        ]
    }

    fn slots_mut(&mut self) -> Vec<(SlotRole, Option<u32>, &mut ColumnarSpine)> {
        vec![
            (SlotRole::JoinLeft, None, &mut self.left_spine),
            (SlotRole::JoinRight, None, &mut self.right_spine),
        ]
    }
}

impl SpineBilinearJoinOp {
    pub(crate) fn new(
        kind: JoinKind,
        left_schema: SchemaRef,
        right_schema: SchemaRef,
        keys: JoinKeySpec,
        residual: Vec<VecExpr>,
        temporal: Option<TemporalSpec>,
        factory: &SpineFactory,
    ) -> Result<Self> {
        if kind == JoinKind::Asof && (!residual.is_empty() || temporal.is_none()) {
            return Err(Error::ViewNotIncremental(
                "ASOF requires indexable equality keys".into(),
            ));
        }
        if !matches!(kind, JoinKind::Inner | JoinKind::Cross | JoinKind::Asof) {
            return Err(Error::InvalidSchema(format!(
                "SpineBilinearJoinOp only supports Inner/Cross/Asof, got {kind:?}"
            )));
        }
        let output_schema = if kind == JoinKind::Asof {
            let nullable = Arc::new(Schema::new(
                right_schema
                    .fields()
                    .iter()
                    .map(|f| f.as_ref().clone().with_nullable(true))
                    .collect::<Vec<_>>(),
            ));
            concat_schemas(&left_schema, &nullable)
        } else {
            concat_schemas(&left_schema, &right_schema)
        };
        let key_spec = if temporal.is_some() {
            SpineKeySpec::External {
                sort_dirs: vec![SortKeyDir::asc(); keys.left_exprs.len() + 1],
                bloom_extractor: keys.bloom_extractor(),
            }
        } else {
            keys.spine_key_spec()
        };
        let left_spine = factory.create_spine(left_schema, key_spec.clone())?;
        let right_spine = factory.create_spine(right_schema, key_spec)?;
        Ok(Self {
            temporal: temporal.map(Box::new),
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
                right_count_update: None,
                left_count_update: None,
                out_delta: factory.empty_snapshot(Arc::clone(&self.output_schema)),
            });
        }

        let keys = &self.keys;
        let expected = keys.bloom_types.as_deref();
        let (staged_left_runs, staged_left_snap) =
            self.left_spine.stage_snapshot_with_keys(d_left, |eb| {
                if let Some(spec) = &self.temporal {
                    return spec.encode(eb, keys, true);
                }
                encode_join_side_keys(eb, &keys.left_exprs, &keys.null_safe, expected, false)
            })?;
        let (staged_right_runs, staged_right_snap) =
            self.right_spine.stage_snapshot_with_keys(d_right, |eb| {
                if let Some(spec) = &self.temporal {
                    return spec.encode(eb, keys, false);
                }
                encode_join_side_keys(eb, &keys.right_exprs, &keys.null_safe, expected, false)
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
        if self.kind == JoinKind::Asof {
            super::temporal::emit_asof(
                &staged_left_snap,
                &old_right_snap,
                &staged_right_snap,
                &new_left_snap,
                &right_update.snapshot(),
                keys,
                &self.output_schema,
                factory,
                &mut consolidator,
            )?;
        } else {
            let band = match self.temporal.as_deref().map(|t| &t.mode) {
                Some(TemporalJoinMode::Band(b)) => Some(b),
                _ => None,
            };
            emit_bilinear(
                &staged_left_snap,
                &old_right_snap,
                &staged_right_snap,
                &new_left_snap,
                &self.keys,
                band,
                &self.residual,
                &self.output_schema,
                factory,
                &mut consolidator,
            )?;
        }
        let out_delta = consolidator.finish()?;
        Ok(PreparedJoinStep {
            left_update,
            right_update,
            right_count_update: None,
            left_count_update: None,
            out_delta,
        })
    }

    pub fn apply_prepared(
        &mut self,
        step: PreparedJoinStep,
    ) -> (SpineSnapshot, RetireSlots<RetiredSpineResources>) {
        let mut retired = RetireSlots::with_capacity(PreparedJoinStep::RETIRED_SPINE_COUNT);
        let out = self.apply_prepared_into(step, &mut retired);
        (out, retired)
    }

    /// [`Self::apply_prepared`] pushing retired owners into caller-provided storage with spare
    /// capacity for [`PreparedJoinStep::RETIRED_SPINE_COUNT`] entries (no Stage-3 allocation).
    pub fn apply_prepared_into(
        &mut self,
        step: PreparedJoinStep,
        retired: &mut RetireSlots<RetiredSpineResources>,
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
    RightOuter,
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
        LeftTransitionMode::RightOuter => {
            let padded = build_right_null_padded_batch(output_schema, left_rb, right_schema)?;
            consolidator.push_wide_weighted_batch(padded, weights)
        }
        LeftTransitionMode::LeftOuter => {
            let padded = build_left_null_padded_batch(output_schema, left_rb, right_schema)?;
            consolidator.push_wide_weighted_batch(padded, weights)
        }
        LeftTransitionMode::Semi | LeftTransitionMode::Anti => {
            consolidator.push_wide_weighted_batch(left_rb.clone(), weights)
        }
    }
}

/// A preserved recursive input X contributes ΔX * emit(E_new) plus
/// X_old * (emit(E_new) - emit(E_old)). The caller supplies one keyed batch
/// of either ΔX or X_old, stripping the round prefix from the latter.
#[allow(clippy::too_many_arguments)]
pub(super) fn emit_feedback_matches(
    kind: JoinKind,
    keys: &JoinKeySpec,
    residual: &[VecExpr],
    joined: &SchemaRef,
    batch: &ExecBatch,
    encoded: &crate::exec::spill::OwnedEncodedKeys,
    skip: usize,
    old: Option<(&SpineSnapshot, Option<&SpineSnapshot>)>,
    new: (&SpineSnapshot, Option<&SpineSnapshot>),
    factory: &SpineFactory,
    cons: &mut DeltaConsolidator,
) -> Result<()> {
    let mode = match kind {
        JoinKind::Left => LeftTransitionMode::LeftOuter,
        JoinKind::Semi => LeftTransitionMode::Semi,
        JoinKind::Anti => LeftTransitionMode::Anti,
        _ => unreachable!(),
    };
    type Side<'a> = (&'a SpineSnapshot, Option<&'a SpineSnapshot>);
    fn lookups<'a>(
        (side, counts): Side<'a>,
        factory: &'a SpineFactory,
    ) -> (Lookups<'a>, Option<SpineWeightProbe>) {
        let side = Lookups::new(
            side,
            factory.target_batch_size,
            &factory.memory,
            factory.cancelled(),
        );
        (side, counts.map(SpineSnapshot::weight_probe))
    }
    let right_schema = new.0.schema();
    let (mut new, mut old) = (lookups(new, factory), old.map(|old| lookups(old, factory)));
    let mut start = 0;
    let mut count_key = Vec::new();
    let mut weights = Vec::with_capacity(batch.num_rows());
    while start < batch.num_rows() {
        let prefix = keys.extract_prefix(&encoded.key_at(start)[skip..])?;
        let mut end = start + 1;
        while end < batch.num_rows() && keys.extract_prefix(&encoded.key_at(end)[skip..])? == prefix
        {
            end += 1;
        }
        let rows = batch.batch.slice(start, end - start);
        // Each lookup only gives up its own blocks when it ends.
        if is_short(&factory.memory) {
            for (side, counts) in std::iter::once(&mut new).chain(&mut old) {
                side.end();
                counts
                    .iter_mut()
                    .for_each(SpineWeightProbe::evict_all_disk_blocks);
            }
        }
        let mut matches =
            |(side, counts): &mut (Lookups<'_>, Option<SpineWeightProbe>)| -> Result<Vec<bool>> {
                if !keys.is_empty() && prefix == [JOIN_NULL_SENTINEL] {
                    return Ok(vec![false; end - start]);
                }
                if let Some(counts) = counts {
                    encode_right_count_key(prefix, &mut count_key);
                    return Ok(vec![counts.get_weight(&count_key)? > 0; end - start]);
                }
                compute_left_batch_residual_matches(
                    false,
                    &rows,
                    side,
                    prefix,
                    residual,
                    joined,
                    factory.target_batch_size,
                    &factory.memory,
                    factory.cancelled(),
                )
            };
        let after = matches(&mut new)?;
        let before = old.as_mut().map(matches).transpose()?;
        for (i, &hit) in after.iter().enumerate() {
            let emit = mode.emit_when_matched();
            let sign =
                i128::from(hit == emit) - i128::from(before.as_ref().is_some_and(|b| b[i] == emit));
            weights.push(sign * i128::from(batch.weights_slice().map_or(1, |w| w[start + i])));
        }
        start = end;
    }
    if weights.iter().any(|&w| w != 0) {
        push_left_rows_delta(mode, &batch.batch, &weights, joined, right_schema, cons)?;
    }
    Ok(())
}

/// Core shared preparation engine for `Left`, `Semi`, and `Anti` joins.
#[allow(clippy::too_many_arguments)]
fn prepare_match_transition_join(
    mode: LeftTransitionMode,
    left_spine: &ColumnarSpine,
    right_spine: &ColumnarSpine,
    right_count_spine: Option<&ColumnarSpine>,
    full: bool,
    left_count_spine: Option<&ColumnarSpine>,
    keys: &JoinKeySpec,
    residual: &[VecExpr],
    joined_schema: &SchemaRef,
    output_schema: &SchemaRef,
    d_left: &SpineSnapshot,
    d_right: &SpineSnapshot,
    factory: &SpineFactory,
) -> Result<PreparedJoinStep> {
    if d_left.is_physically_empty() && d_right.is_physically_empty() {
        let right_count_update = match right_count_spine {
            Some(rc) => Some(rc.prepare_delta(&ExecBatch::empty(Arc::clone(rc.schema())))?),
            None => None,
        };
        return Ok(PreparedJoinStep {
            left_update: left_spine
                .prepare_delta(&ExecBatch::empty(Arc::clone(left_spine.schema())))?,
            right_update: right_spine
                .prepare_delta(&ExecBatch::empty(Arc::clone(right_spine.schema())))?,
            right_count_update,
            left_count_update: left_count_spine.map(ColumnarSpine::noop_update),
            out_delta: factory.empty_snapshot(Arc::clone(output_schema)),
        });
    }

    let expected = keys.bloom_types.as_deref();
    // Left side retains NULL-key rows under `JOIN_NULL_SENTINEL` so Left/Anti emit exact unmatched rows.
    let (staged_left_runs, staged_left_snap) = left_spine
        .stage_snapshot_with_keys(d_left, |eb| {
            encode_join_side_keys(eb, &keys.left_exprs, &keys.null_safe, expected, true)
        })?;
    let (staged_right_runs, staged_right_snap) = right_spine
        .stage_snapshot_with_keys(d_right, |eb| {
            encode_join_side_keys(eb, &keys.right_exprs, &keys.null_safe, expected, full)
        })?;

    let old_left_snap = left_spine.snapshot();
    let old_right_snap = right_spine.snapshot();
    let left_update = left_spine.prepare_from_staged_runs_inner(staged_left_runs, true)?;
    let right_update = right_spine.prepare_from_staged_runs_inner(staged_right_runs, true)?;
    let new_left_snap = left_update.snapshot();
    let new_right_snap = right_update.snapshot();

    let mut consolidator = factory.create_temp_consolidator(Arc::clone(output_schema));

    // For LeftOuter, emit exact inner bilinear pairs first.
    if mode == LeftTransitionMode::LeftOuter {
        emit_bilinear(
            &staged_left_snap,
            &old_right_snap,
            &staged_right_snap,
            &new_left_snap,
            keys,
            None,
            residual,
            output_schema,
            factory,
            &mut consolidator,
        )?;
    }

    let right_count_update = emit_transitions(
        mode,
        right_count_spine,
        keys,
        residual,
        joined_schema,
        output_schema,
        &staged_left_snap,
        &old_left_snap,
        &new_left_snap,
        &staged_right_snap,
        &old_right_snap,
        &new_right_snap,
        factory,
        &mut consolidator,
    )?;
    let left_count_update = if full {
        emit_transitions(
            LeftTransitionMode::RightOuter,
            left_count_spine,
            keys,
            residual,
            joined_schema,
            output_schema,
            &staged_right_snap,
            &old_right_snap,
            &new_right_snap,
            &staged_left_snap,
            &old_left_snap,
            &new_left_snap,
            factory,
            &mut consolidator,
        )?
    } else {
        None
    };
    let out_delta = consolidator.finish()?;
    Ok(PreparedJoinStep {
        left_update,
        right_update,
        right_count_update,
        left_count_update,
        out_delta,
    })
}

/// Run once per preserved side. In the reverse pass the probe is the SQL right
/// row, but residual expressions and padded output still use SQL column order.
#[allow(clippy::too_many_arguments)]
fn emit_transitions(
    mode: LeftTransitionMode,
    right_count_spine: Option<&ColumnarSpine>,
    keys: &JoinKeySpec,
    residual: &[VecExpr],
    joined_schema: &SchemaRef,
    output_schema: &SchemaRef,
    staged_left_snap: &SpineSnapshot,
    old_left_snap: &SpineSnapshot,
    new_left_snap: &SpineSnapshot,
    staged_right_snap: &SpineSnapshot,
    old_right_snap: &SpineSnapshot,
    new_right_snap: &SpineSnapshot,
    factory: &SpineFactory,
    consolidator: &mut DeltaConsolidator,
) -> Result<Option<PreparedSpineUpdate>> {
    let right_schema = old_right_snap.schema();
    let emit_when_matched = mode.emit_when_matched();
    let old_rc_snap = right_count_spine.map(ColumnarSpine::snapshot);
    let right_count_update = right_count_spine
        .map(|rc| {
            prepare_right_count_update(
                rc,
                staged_right_snap,
                keys,
                factory.target_batch_size,
                factory.cancelled(),
            )
        })
        .transpose()?;
    let new_rc_snap = right_count_update
        .as_ref()
        .map(PreparedSpineUpdate::snapshot);
    // Merge-walk distinct touched join-key prefixes across `staged_left_snap` and `staged_right_snap`.
    let cancelled = factory.cancelled();
    let mut left_prefixes = DistinctPrefixIter::new(staged_left_snap, keys, cancelled)?;
    let mut right_prefixes = DistinctPrefixIter::new(staged_right_snap, keys, cancelled)?;
    let mut next_lp = left_prefixes.next_prefix()?;
    let mut next_rp = right_prefixes.next_prefix()?;

    // Forward-sweeping cached probes shared across all sorted touched prefixes (`F-022`).
    let mut old_left_probe = old_left_snap.weight_probe();
    let mut old_rc_probe = old_rc_snap.as_ref().map(SpineSnapshot::weight_probe);
    let mut new_rc_probe = new_rc_snap.as_ref().map(SpineSnapshot::weight_probe);
    let of = |snap| Lookups::new(snap, factory.target_batch_size, &factory.memory, cancelled);
    let mut staged_left = of(staged_left_snap);
    let (mut old_left, mut new_left) = (of(old_left_snap), of(new_left_snap));
    let (mut old_right, mut new_right) = (of(old_right_snap), of(new_right_snap));
    let mut rc_key_buf = Vec::new();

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
        // Each lookup only gives up its own blocks when it ends. Those of the others would stay until
        // their next one.
        if is_short(&factory.memory) {
            for lookups in [
                &mut staged_left,
                &mut old_left,
                &mut new_left,
                &mut old_right,
                &mut new_right,
            ] {
                lookups.end();
            }
            old_left_probe.evict_all_disk_blocks();
            for counts in old_rc_probe.iter_mut().chain(&mut new_rc_probe) {
                counts.evict_all_disk_blocks();
            }
        }

        // NULL-sentinel left rows NEVER match any right row (`matched == false` always).
        if !keys.is_empty() && prefix.as_slice() == [JOIN_NULL_SENTINEL] {
            if !emit_when_matched {
                emit_left_delta_exact_positive_change(
                    mode,
                    &mut staged_left,
                    &mut old_left_probe,
                    &prefix,
                    output_schema,
                    right_schema,
                    consolidator,
                )?;
            }
            continue;
        }

        if residual.is_empty() {
            // O(log B) per-prefix match-count probe via `right_count_spine` (`F-022`), avoiding
            // scanning `O(prefix_rows)` right rows on hot join keys.
            encode_right_count_key(&prefix, &mut rc_key_buf);
            let old_rm = old_rc_probe
                .as_mut()
                .expect("right_count_spine present when residual is empty")
                .get_weight(&rc_key_buf)?;
            let new_rm = if right_touched {
                new_rc_probe
                    .as_mut()
                    .expect("right_count_spine present when residual is empty")
                    .get_weight(&rc_key_buf)?
            } else {
                old_rm
            };
            let old_matched = old_rm > 0;
            let new_matched = new_rm > 0;

            if old_matched == new_matched {
                if left_touched && new_matched == emit_when_matched {
                    emit_left_delta_exact_positive_change(
                        mode,
                        &mut staged_left,
                        &mut old_left_probe,
                        &prefix,
                        output_schema,
                        right_schema,
                        consolidator,
                    )?;
                }
            } else if new_matched == emit_when_matched {
                // Transitioned from not-emitting -> emitting: emit +w for all positive rows in new_left[prefix].
                emit_all_positive_left_under_prefix(
                    mode,
                    &mut new_left,
                    &prefix,
                    1,
                    output_schema,
                    right_schema,
                    consolidator,
                )?;
            } else {
                // Transitioned from emitting -> not-emitting: emit -w for all positive rows in old_left[prefix].
                emit_all_positive_left_under_prefix(
                    mode,
                    &mut old_left,
                    &prefix,
                    -1,
                    output_schema,
                    right_schema,
                    consolidator,
                )?;
            }
        } else {
            // General path with residual predicate.
            if !right_touched {
                // Only `staged_left[prefix]` rows changed; right state is unchanged (`old_right_snap`).
                staged_left.seek_prefix(&prefix)?;
                while let Some((eb, enc)) = staged_left.next_batch()? {
                    let n = eb.num_rows();
                    if n == 0 {
                        continue;
                    }
                    let matched = compute_left_batch_residual_matches(
                        mode == LeftTransitionMode::RightOuter,
                        &eb.batch,
                        &mut old_right,
                        &prefix,
                        residual,
                        joined_schema,
                        factory.target_batch_size,
                        &factory.memory,
                        factory.cancelled(),
                    )?;
                    let ws = eb.weights_slice();
                    let mut out_ws = Vec::with_capacity(n);
                    let mut any_non_zero = false;
                    for (row, &is_m) in matched.iter().enumerate() {
                        if is_m == emit_when_matched {
                            let dw = i128::from(ws.map_or(1i64, |s| s[row]));
                            let old_l = old_left_probe.get_weight(enc.key_at(row))?;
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
                            consolidator,
                        )?;
                    }
                }
            } else {
                // Both old and new right sets may differ: retract old emitting rows, insert new emitting rows.
                for (sign, left, right) in [
                    (-1i128, &mut old_left, &mut old_right),
                    (1i128, &mut new_left, &mut new_right),
                ] {
                    if left.snap.is_physically_empty() {
                        continue;
                    }
                    left.seek_prefix(&prefix)?;
                    while let Some(eb) = left.next_payload_batch()? {
                        let n = eb.num_rows();
                        if n == 0 {
                            continue;
                        }
                        let matched = compute_left_batch_residual_matches(
                            mode == LeftTransitionMode::RightOuter,
                            &eb.batch,
                            right,
                            &prefix,
                            residual,
                            joined_schema,
                            factory.target_batch_size,
                            &factory.memory,
                            factory.cancelled(),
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
                                consolidator,
                            )?;
                        }
                    }
                }
            }
        }
    }

    drop(old_left_probe);
    drop(old_rc_probe);
    drop(new_rc_probe);
    drop(left_prefixes);
    drop(right_prefixes);

    Ok(right_count_update)
}

#[allow(clippy::too_many_arguments)]
fn emit_left_delta_exact_positive_change(
    mode: LeftTransitionMode,
    staged_left: &mut Lookups<'_>,
    old_left_probe: &mut SpineWeightProbe,
    prefix: &[u8],
    output_schema: &SchemaRef,
    right_schema: &SchemaRef,
    consolidator: &mut DeltaConsolidator,
) -> Result<()> {
    staged_left.seek_prefix(prefix)?;
    while let Some((eb, enc)) = staged_left.next_batch()? {
        let n = eb.num_rows();
        if n == 0 {
            continue;
        }
        let ws = eb.weights_slice();
        let mut out_ws = Vec::with_capacity(n);
        let mut any_non_zero = false;
        for row in 0..n {
            let dw = i128::from(ws.map_or(1i64, |s| s[row]));
            let old_l = old_left_probe.get_weight(enc.key_at(row))?;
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
    left: &mut Lookups<'_>,
    prefix: &[u8],
    sign: i128,
    output_schema: &SchemaRef,
    right_schema: &SchemaRef,
    consolidator: &mut DeltaConsolidator,
) -> Result<()> {
    if left.snap.is_physically_empty() {
        return Ok(());
    }
    left.seek_prefix(prefix)?;
    while let Some(eb) = left.next_payload_batch()? {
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
    full: bool,
    left_count_spine: Option<ColumnarSpine>,
    keys: JoinKeySpec,
    residual: Vec<VecExpr>,
    output_schema: SchemaRef,
    left_spine: ColumnarSpine,
    right_spine: ColumnarSpine,
    /// Per-join-key-prefix net right-side weight spine (present whenever `residual.is_empty()`).
    right_count_spine: Option<ColumnarSpine>,
}

impl StateSlots for SpineOuterJoinOp {
    fn slots(&self) -> Vec<(SlotRole, Option<u32>, &ColumnarSpine)> {
        let mut out = vec![
            (SlotRole::JoinLeft, None, &self.left_spine),
            (SlotRole::JoinRight, None, &self.right_spine),
        ];
        out.extend(
            self.right_count_spine
                .iter()
                .map(|s| (SlotRole::JoinRightCount, None, s)),
        );
        out.extend(
            self.left_count_spine
                .iter()
                .map(|s| (SlotRole::JoinLeftCount, None, s)),
        );
        out
    }

    fn slots_mut(&mut self) -> Vec<(SlotRole, Option<u32>, &mut ColumnarSpine)> {
        let mut out = vec![
            (SlotRole::JoinLeft, None, &mut self.left_spine),
            (SlotRole::JoinRight, None, &mut self.right_spine),
        ];
        out.extend(
            self.right_count_spine
                .iter_mut()
                .map(|s| (SlotRole::JoinRightCount, None, s)),
        );
        out.extend(
            self.left_count_spine
                .iter_mut()
                .map(|s| (SlotRole::JoinLeftCount, None, s)),
        );
        out
    }
}

impl SpineOuterJoinOp {
    pub(crate) fn new(
        left_schema: SchemaRef,
        right_schema: SchemaRef,
        keys: JoinKeySpec,
        residual: Vec<VecExpr>,
        factory: &SpineFactory,
    ) -> Self {
        let nullable = Arc::new(Schema::new(
            right_schema
                .fields()
                .iter()
                .map(|f| f.as_ref().clone().with_nullable(true))
                .collect::<Vec<_>>(),
        ));
        let output_schema = concat_schemas(&left_schema, &nullable);
        let key_spec = keys.spine_key_spec();
        let left_spine = factory
            .create_spine(left_schema, key_spec.clone())
            .expect("JoinKeySpec SpineKeySpec is always valid");
        let right_spine = factory
            .create_spine(right_schema, key_spec)
            .expect("JoinKeySpec SpineKeySpec is always valid");
        let right_count_spine = if residual.is_empty() {
            Some(
                factory
                    .create_spine(right_count_schema(), SpineKeySpec::FullRow)
                    .expect("right_count FullRow SpineKeySpec is always valid"),
            )
        } else {
            None
        };
        Self {
            full: false,
            left_count_spine: None,
            keys,
            residual,
            output_schema,
            left_spine,
            right_spine,
            right_count_spine,
        }
    }

    pub(crate) fn preserve_right(mut self, factory: &SpineFactory) -> Result<Self> {
        self.full = true;
        if self.residual.is_empty() {
            self.left_count_spine =
                Some(factory.create_spine(right_count_schema(), SpineKeySpec::FullRow)?);
        }
        Ok(self)
    }

    pub fn kind(&self) -> JoinKind {
        if self.full {
            JoinKind::Full
        } else {
            JoinKind::Left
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
            self.right_count_spine.as_ref(),
            self.full,
            self.left_count_spine.as_ref(),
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
    ) -> (SpineSnapshot, RetireSlots<RetiredSpineResources>) {
        let mut retired = RetireSlots::with_capacity(PreparedJoinStep::RETIRED_SPINE_COUNT);
        let out = self.apply_prepared_into(step, &mut retired);
        (out, retired)
    }

    /// [`Self::apply_prepared`] pushing retired owners into caller-provided storage with spare
    /// capacity for [`PreparedJoinStep::RETIRED_SPINE_COUNT`] entries (no Stage-3 allocation).
    pub fn apply_prepared_into(
        &mut self,
        step: PreparedJoinStep,
        retired: &mut RetireSlots<RetiredSpineResources>,
    ) -> SpineSnapshot {
        retired.push(self.left_spine.apply_prepared(step.left_update));
        retired.push(self.right_spine.apply_prepared(step.right_update));
        if let (Some(rc_spine), Some(rc_upd)) =
            (&mut self.right_count_spine, step.right_count_update)
        {
            retired.push(rc_spine.apply_prepared(rc_upd));
        }
        if let (Some(spine), Some(update)) = (&mut self.left_count_spine, step.left_count_update) {
            retired.push(spine.apply_prepared(update));
        }
        step.out_delta
    }

    pub fn stats(&self) -> (SpineStats, SpineStats, Option<SpineStats>) {
        (
            self.left_spine.stats(),
            self.right_spine.stats(),
            self.right_count_spine.as_ref().map(ColumnarSpine::stats),
        )
    }

    pub fn flush_to_disk(&mut self, sync_data: bool) -> Result<()> {
        if let Some(spine) = &mut self.left_count_spine {
            spine.flush_all_to_disk(sync_data)?;
        }
        let _ = self.left_spine.flush_all_to_disk(sync_data)?;
        let _ = self.right_spine.flush_all_to_disk(sync_data)?;
        if let Some(ref mut rc_spine) = self.right_count_spine {
            let _ = rc_spine.flush_all_to_disk(sync_data)?;
        }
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
    /// Per-join-key-prefix net right-side weight spine (present whenever `residual.is_empty()`).
    right_count_spine: Option<ColumnarSpine>,
}

impl StateSlots for SpineSemiJoinOp {
    fn slots(&self) -> Vec<(SlotRole, Option<u32>, &ColumnarSpine)> {
        let mut out = vec![
            (SlotRole::JoinLeft, None, &self.left_spine),
            (SlotRole::JoinRight, None, &self.right_spine),
        ];
        out.extend(
            self.right_count_spine
                .iter()
                .map(|s| (SlotRole::JoinRightCount, None, s)),
        );
        out
    }

    fn slots_mut(&mut self) -> Vec<(SlotRole, Option<u32>, &mut ColumnarSpine)> {
        let mut out = vec![
            (SlotRole::JoinLeft, None, &mut self.left_spine),
            (SlotRole::JoinRight, None, &mut self.right_spine),
        ];
        out.extend(
            self.right_count_spine
                .iter_mut()
                .map(|s| (SlotRole::JoinRightCount, None, s)),
        );
        out
    }
}

impl SpineSemiJoinOp {
    pub(crate) fn new(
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
        let left_spine = factory.create_spine(left_schema, key_spec.clone())?;
        let right_spine = factory.create_spine(right_schema, key_spec)?;
        let right_count_spine = if residual.is_empty() {
            Some(factory.create_spine(right_count_schema(), SpineKeySpec::FullRow)?)
        } else {
            None
        };
        Ok(Self {
            kind,
            keys,
            residual,
            joined_schema,
            output_schema,
            left_spine,
            right_spine,
            right_count_spine,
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
            self.right_count_spine.as_ref(),
            false,
            None,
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
    ) -> (SpineSnapshot, RetireSlots<RetiredSpineResources>) {
        let mut retired = RetireSlots::with_capacity(PreparedJoinStep::RETIRED_SPINE_COUNT);
        let out = self.apply_prepared_into(step, &mut retired);
        (out, retired)
    }

    /// [`Self::apply_prepared`] pushing retired owners into caller-provided storage with spare
    /// capacity for [`PreparedJoinStep::RETIRED_SPINE_COUNT`] entries (no Stage-3 allocation).
    pub fn apply_prepared_into(
        &mut self,
        step: PreparedJoinStep,
        retired: &mut RetireSlots<RetiredSpineResources>,
    ) -> SpineSnapshot {
        retired.push(self.left_spine.apply_prepared(step.left_update));
        retired.push(self.right_spine.apply_prepared(step.right_update));
        if let (Some(rc_spine), Some(rc_upd)) =
            (&mut self.right_count_spine, step.right_count_update)
        {
            retired.push(rc_spine.apply_prepared(rc_upd));
        }
        step.out_delta
    }

    pub fn stats(&self) -> (SpineStats, SpineStats, Option<SpineStats>) {
        (
            self.left_spine.stats(),
            self.right_spine.stats(),
            self.right_count_spine.as_ref().map(ColumnarSpine::stats),
        )
    }

    pub fn flush_to_disk(&mut self, sync_data: bool) -> Result<()> {
        let _ = self.left_spine.flush_all_to_disk(sync_data)?;
        let _ = self.right_spine.flush_all_to_disk(sync_data)?;
        if let Some(ref mut rc_spine) = self.right_count_spine {
            let _ = rc_spine.flush_all_to_disk(sync_data)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::exec::spill::SpillManager;
    use crate::test_alloc::AllocScope;
    use arrow_array::StringViewArray;

    fn one_wide_row(name: &str, len: usize) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new(
            name,
            ArrowDataType::Utf8View,
            false,
        )]));
        let value = "y".repeat(len);
        RecordBatch::try_new(
            schema,
            vec![Arc::new(StringViewArray::from(vec![value.as_str()]))],
        )
        .unwrap()
    }

    /// `F-006`: a join tile holding one pair that cannot be admitted fails with
    /// `MemoryLimitExceeded` before gathering, concatenating, or evaluating anything.
    #[test]
    fn dbsp_join_tile_refused_singleton_allocates_nothing() {
        let dir =
            std::env::temp_dir().join(format!("fdb_dbsp_join_tile_refusal_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let mem = Arc::new(MemoryManager::new(64 * 1024, 0.9));
        let spill = Arc::new(SpillManager::open_for_database(&dir, None, None).unwrap());
        let factory = SpineFactory::ephemeral(Arc::clone(&mem), spill, 32 * 1024, 64, None);
        let left = one_wide_row("l", 16 * 1024);
        let right = one_wide_row("r", 16 * 1024);
        let output_schema = Arc::new(Schema::new(vec![
            Field::new("l", ArrowDataType::Utf8View, false),
            Field::new("r", ArrowDataType::Utf8View, false),
        ]));
        let mut consolidator = factory.create_temp_consolidator(Arc::clone(&output_schema));
        let est = joined_pair_bytes(&left, &right, &[0], &[0]);
        let mut hog = mem.reserve("hog", None);
        hog.try_grow(mem.limit_bytes() - est / 2).unwrap();

        let scope = AllocScope::start();
        let refused = flush_join_tile(
            &output_schema,
            &left,
            &right,
            &[0],
            &[0],
            &[1],
            est,
            &[],
            &mem,
            &mut consolidator,
        );
        let metrics = scope.snapshot();
        drop(scope);
        assert!(
            matches!(refused, Err(Error::MemoryLimitExceeded { .. })),
            "{refused:?}"
        );
        assert_eq!(metrics.alloc_count, 0, "{metrics:?}");
        drop(hog);
        drop(consolidator);
        assert_eq!(mem.used_bytes(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }
}

#[test]
fn tagged_join_prefix_round_trips_mixed_families_without_consuming_the_tie() {
    use crate::types::Value;
    let layout = JoinLayout::spine(3, &[true, false, false], None).unwrap();
    let mut bytes = Vec::new();
    for val in [
        Value::VarChar("a\0b".into()),
        Value::VarBytes(vec![0, 255]),
        Value::Timestamp(42),
        Value::Int32(-1),
    ] {
        let keys = [Value::Null, val, Value::UInt64(u64::MAX)].map(ColumnarValue::Scalar);
        assert!(layout.encode(&keys, 0, &mut bytes, None).unwrap());
        let n = bytes.len();
        bytes.extend([0x20, 0xff, 0x01]);
        assert_eq!(scan_dynamic_join_prefix(&bytes, 3).unwrap(), &bytes[..n]);
        assert!(scan_dynamic_join_prefix(&bytes[..n - 1], 3).is_err());
    }
}
