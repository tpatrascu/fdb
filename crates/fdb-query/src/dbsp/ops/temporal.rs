//! Temporal traces use the same staged installation, checkpoint slots and
//! retirement path as equijoins. Only the key and delta computation differ.
use super::{
    DeltaConsolidator, SpineFactory,
    join::{JoinKeySpec, flush_join_tile},
};
use crate::error::Result;
use crate::exec::batch::ExecBatch;
use crate::exec::block::EncodedKeys;
use crate::exec::keys::{
    JoinLayout, decode_ordered_timestamp_at, encode_temporal_bounds, encode_temporal_join_keys,
    encode_temporal_predecessor_bounds,
};
use crate::exec::pipeline::join::TemporalJoinMode;
use crate::exec::spill::{
    JOIN_NULL_SENTINEL, SortKeyDir, SpineSnapshot, run_file::spill_gather_row_bytes,
};
use crate::exec::vec_expr::VecExpr;
use crate::types::Value;
use arrow_array::{RecordBatch, UInt32Array, new_null_array};
use arrow_schema::SchemaRef;
use std::sync::Arc;

pub(crate) struct TemporalSpec {
    pub left: VecExpr,
    pub right: VecExpr,
    pub mode: TemporalJoinMode,
}

impl TemporalSpec {
    pub fn encode(
        &self,
        batch: &ExecBatch,
        keys: &JoinKeySpec,
        left: bool,
    ) -> Result<Option<(ExecBatch, EncodedKeys)>> {
        let (exprs, ts) = if left {
            (&keys.left_exprs, &self.left)
        } else {
            (&keys.right_exprs, &self.right)
        };
        let layout = JoinLayout::spine(exprs.len(), &keys.null_safe, keys.bloom_types.as_deref())?;
        let eq = exprs
            .iter()
            .map(|e| e.eval(&batch.batch, &[]))
            .collect::<Result<Vec<_>>>()?;
        let ts = ts.eval(&batch.batch, &[])?;
        let mut tie = batch.batch.clone();
        if let TemporalJoinMode::Asof { tie_col_indices } = &self.mode
            && !left
        {
            // Append any hidden columns last to keep distinct stored identities.
            let mut indices = tie_col_indices.clone();
            indices.extend((0..tie.num_columns()).filter(|i| !tie_col_indices.contains(i)));
            tie = tie.project(&indices)?;
        }
        let (kept, encoded) = encode_temporal_join_keys(
            &tie,
            layout,
            &eq,
            &ts,
            SortKeyDir::asc(),
            left && matches!(self.mode, TemporalJoinMode::Asof { .. }),
        )?;
        if kept.is_empty() {
            return Ok(None);
        }
        let kept = if kept.len() == batch.num_rows() {
            batch.clone()
        } else {
            batch
                .take(&UInt32Array::from(kept))?
                .compact_sparse_views()?
        };
        Ok(Some((kept, encoded)))
    }
}

/// F(L',R') - F(L,R) = F(ΔL,R) + [F(L',R') - F(L',R)].
/// Successive points of the union of the two right timelines partition
/// the left timeline into disjoint intervals with constant winners. Only a
/// changed right timestamp can start an interval with different winners.
/// This avoids materializing a set of affected rows, even for an open suffix.
#[allow(clippy::too_many_arguments)]
pub(super) fn emit_asof(
    dl: &SpineSnapshot,
    old: &SpineSnapshot,
    dr: &SpineSnapshot,
    left: &SpineSnapshot,
    new: &SpineSnapshot,
    keys: &JoinKeySpec,
    schema: &SchemaRef,
    factory: &SpineFactory,
    out: &mut DeltaConsolidator,
) -> Result<()> {
    let dir = SortKeyDir::asc();
    let cancel = factory.cancelled();
    let bloom = keys.bloom_types.is_some();
    let nullable = Arc::new(arrow_schema::Schema::new(
        old.schema()
            .fields()
            .iter()
            .map(|f| f.as_ref().clone().with_nullable(true))
            .collect::<Vec<_>>(),
    ));
    let null_row = RecordBatch::try_new(
        nullable,
        old.schema()
            .fields()
            .iter()
            .map(|f| new_null_array(f.data_type(), 1))
            .collect(),
    )?;
    let (_candidates, cap) = super::join::admit_candidate_capacity(
        &factory.memory,
        24,
        factory.target_batch_size.clamp(1, 1024),
    )?;
    let mut indices = Vec::with_capacity(cap);
    let zeroes = vec![0; cap];
    let mut weights = Vec::with_capacity(cap);
    let mut emit = |batch: &ExecBatch,
                    range: std::ops::Range<usize>,
                    right: Option<&ExecBatch>,
                    sign: i128|
     -> Result<()> {
        let r = right.map_or(&null_row, |b| &b.batch);
        let right_bytes = spill_gather_row_bytes(r, 0).saturating_add(24);
        for start in range.clone().step_by(cap) {
            factory.check_cancelled()?;
            indices.clear();
            weights.clear();
            let mut bytes = 0usize;
            for i in start..range.end.min(start + cap) {
                indices.push(i as u32);
                weights.push(i128::from(batch.weights_slice().map_or(1, |w| w[i])) * sign);
                bytes = bytes
                    .saturating_add(spill_gather_row_bytes(&batch.batch, i))
                    .saturating_add(right_bytes);
            }
            flush_join_tile(
                schema,
                &batch.batch,
                r,
                &indices,
                &zeroes[..indices.len()],
                &weights,
                bytes,
                &[],
                &factory.memory,
                out,
            )?;
        }
        Ok(())
    };
    let mut old_pred = old.reusable_predecessor_cursor()?;
    let mut changes = dl.scan_all(cancel)?;
    while let Some((batch, k)) = changes.next_batch()? {
        let mut i = 0;
        while i < batch.num_rows() {
            let key = k.key_at(i);
            let prefix = keys.extract_prefix(key)?;
            let ts = decode_ordered_timestamp_at(key, prefix.len(), true)?;
            let winner = if prefix != [JOIN_NULL_SENTINEL]
                && let Some(s) = ts
                && let Some(b) = encode_temporal_predecessor_bounds(
                    prefix,
                    dir,
                    &Value::Timestamp(s),
                    true,
                    bloom,
                ) {
                old_pred.seek_le(&b.lo, b.hi.as_deref(), b.bloom_prefix.as_deref(), cancel)?
            } else {
                None
            };
            let point = &key[..prefix.len() + if ts.is_some() { 9 } else { 1 }];
            let mut end = i + 1;
            while end < batch.num_rows() && k.key_at(end).starts_with(point) {
                end += 1;
            }
            emit(&batch, i..end, winner.as_ref().map(|h| &h.batch), 1)?;
            i = end;
        }
    }
    drop(changes);
    if dr.is_physically_empty() || left.is_physically_empty() {
        return Ok(());
    }
    let mut new_pred = new.reusable_predecessor_cursor()?;
    let mut before = old.reusable_range_cursor(1)?;
    let mut after = new.reusable_range_cursor(1)?;
    let mut previous = Vec::new();
    let mut changes = dr.scan_all(cancel)?;
    while let Some((batch, k)) = changes.next_batch()? {
        for i in 0..batch.num_rows() {
            let key = k.key_at(i);
            let prefix = keys.extract_prefix(key)?;
            let Some(s) = decode_ordered_timestamp_at(key, prefix.len(), true)? else {
                continue;
            };
            let point = &key[..prefix.len() + 9];
            if previous == point {
                continue;
            }
            previous.clear();
            previous.extend_from_slice(point);
            let Some(b) =
                encode_temporal_predecessor_bounds(prefix, dir, &Value::Timestamp(s), true, bloom)
            else {
                continue;
            };
            let a = old_pred.seek_le_keyed(
                &b.lo,
                b.hi.as_deref(),
                b.bloom_prefix.as_deref(),
                cancel,
            )?;
            let z = new_pred.seek_le_keyed(
                &b.lo,
                b.hi.as_deref(),
                b.bloom_prefix.as_deref(),
                cancel,
            )?;
            if a.as_ref().and_then(|h| h.key.as_ref()).map(|k| k.key_at(0))
                == z.as_ref().and_then(|h| h.key.as_ref()).map(|k| k.key_at(0))
            {
                continue;
            }
            let end = before
                .next_live_timestamp(prefix, dir, Some(s), bloom, cancel)?
                .into_iter()
                .chain(after.next_live_timestamp(prefix, dir, Some(s), bloom, cancel)?)
                .min()
                .map(Value::Timestamp);
            let Some(span) = encode_temporal_bounds(
                prefix,
                dir,
                Some((&Value::Timestamp(s), true)),
                end.as_ref().map(|v| (v, false)),
                bloom,
            ) else {
                continue;
            };

            #[cfg(any(test, feature = "test-hooks"))]
            crate::exec::profile::count("asof_spans", 1);
            let mut rows = left.seek_range_iter_with_bloom(
                &span.lo,
                span.hi.as_deref(),
                span.bloom_prefix.as_deref(),
                cancel,
            )?;
            while let Some(l) = rows.next_payload_batch()? {
                #[cfg(any(test, feature = "test-hooks"))]
                crate::exec::profile::count("asof_affected_rows", l.num_rows());

                emit(&l, 0..l.num_rows(), a.as_ref().map(|h| &h.batch), -1)?;
                emit(&l, 0..l.num_rows(), z.as_ref().map(|h| &h.batch), 1)?;
            }
        }
    }
    Ok(())
}
