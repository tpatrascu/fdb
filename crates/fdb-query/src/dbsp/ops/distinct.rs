//! Out-of-core spine-backed incremental `DISTINCT` operator (`SpineDistinctOp`).
//!
//! Maintains exact integrated input weights (preserving negative weights for `EXCEPT`) in a
//! `FullRow` [`ColumnarSpine`] and emits `+1` on `old <= 0 && new > 0` and `-1` on
//! `old > 0 && new <= 0`.

use std::sync::Arc;

use arrow_array::Int64Array;
use arrow_schema::SchemaRef;

use crate::dbsp::ops::{SlotRole, SpineFactory, StateSlots, take_rows_compact};
use crate::error::{Error, Result};
use crate::exec::batch::ExecBatch;
use crate::exec::spill::run_file::spill_gather_row_bytes;
use crate::exec::spill::{
    ColumnarSpine, PreparedSpineUpdate, ReservationKind, RetiredSpineResources, SpineKeySpec,
    SpineSnapshot, SpineStats, exec_batch_memory_bytes,
};

pub struct PreparedDistinctStep {
    spine_update: PreparedSpineUpdate,
    out_delta: SpineSnapshot,
}

impl PreparedDistinctStep {
    #[inline]
    pub fn out_delta(&self) -> &SpineSnapshot {
        &self.out_delta
    }

    #[inline]
    pub fn added_compactions(&self) -> u64 {
        self.spine_update.added_compactions()
    }
}

pub struct SpineDistinctOp {
    schema: SchemaRef,
    spine: ColumnarSpine,
}

impl StateSlots for SpineDistinctOp {
    fn slots(&self) -> Vec<(SlotRole, Option<u32>, &ColumnarSpine)> {
        vec![(SlotRole::Distinct, None, &self.spine)]
    }

    fn slots_mut(&mut self) -> Vec<(SlotRole, Option<u32>, &mut ColumnarSpine)> {
        vec![(SlotRole::Distinct, None, &mut self.spine)]
    }
}

impl SpineDistinctOp {
    pub(crate) fn new(schema: SchemaRef, factory: &SpineFactory) -> Self {
        let spine = factory
            .create_spine(Arc::clone(&schema), SpineKeySpec::FullRow)
            .expect("FullRow SpineKeySpec is always valid");
        Self { schema, spine }
    }

    pub fn prepare_step(
        &self,
        delta: &SpineSnapshot,
        factory: &SpineFactory,
    ) -> Result<PreparedDistinctStep> {
        if delta.is_physically_empty() {
            return Ok(PreparedDistinctStep {
                spine_update: self
                    .spine
                    .prepare_delta(&ExecBatch::empty(Arc::clone(&self.schema)))?,
                out_delta: factory.empty_snapshot(Arc::clone(&self.schema)),
            });
        }
        // The input can be sorted on an unrelated prefix. Probe and publish
        // exactly the same consolidated FullRow keys, in monotone order.
        if delta.schema() != &self.schema {
            return Err(Error::InvalidSchema(
                "DISTINCT input schema mismatch".into(),
            ));
        }
        let (staged, normalized) = self.spine.stage_snapshot_with_keys(delta, |eb| {
            Ok(Some((
                eb.clone(),
                SpineKeySpec::FullRow.encode_keys(&eb.batch)?,
            )))
        })?;
        let old_snap = self.spine.snapshot();
        let mut old_probe = old_snap.weight_probe();
        let mut consolidator = factory.create_temp_consolidator(Arc::clone(&self.schema));
        let cancelled = factory.cancelled();
        let mut iter = normalized.scan_all(cancelled)?;

        while let Some((eb, keys)) = iter.next_batch()? {
            let n = eb.num_rows();
            if n == 0 {
                continue;
            }
            let ws = eb.weights_slice();
            let mut emit_indices: Vec<u32> = Vec::new();
            let mut emit_weights: Vec<i64> = Vec::new();

            for row in 0..n {
                let dw = i128::from(ws.map_or(1i64, |s| s[row]));
                if dw == 0 {
                    continue;
                }
                let old_w = old_probe.get_weight(keys.key_at(row))?;
                let new_w = old_w
                    .checked_add(dw)
                    .ok_or_else(|| Error::SqlExec("DISTINCT weight overflow".into()))?;
                if new_w != 0 && i64::try_from(new_w).is_err() {
                    return Err(Error::SqlExec("DISTINCT weight overflow".into()));
                }
                let out_w = if old_w <= 0 && new_w > 0 {
                    1i64
                } else if old_w > 0 && new_w <= 0 {
                    -1i64
                } else {
                    0i64
                };
                if out_w != 0 {
                    emit_indices.push(row as u32);
                    emit_weights.push(out_w);
                }
            }
            if !emit_indices.is_empty() {
                // Admit the gathered survivors and their weights before materializing them.
                let mut out_res = factory.memory.reserve_with_kind(
                    "dbsp_distinct_out",
                    ReservationKind::Spine,
                    None,
                );
                let est = emit_indices.iter().fold(0usize, |total, &row| {
                    total
                        .saturating_add(spill_gather_row_bytes(&eb.batch, row as usize))
                        .saturating_add(size_of::<i64>())
                });
                out_res.try_grow(est)?;
                let rb = take_rows_compact(&self.schema, &eb.batch, &emit_indices)?;
                drop(emit_indices);
                let out_eb = ExecBatch::with_weights(rb, Int64Array::from(emit_weights))?;
                out_res.resize(exec_batch_memory_bytes(&out_eb))?;
                let out_eb = out_eb.attach_reservation(out_res);
                consolidator.push_batch(&out_eb)?;
            }
        }

        drop(old_probe);
        drop(iter);
        let spine_update = self.spine.prepare_from_staged_runs_inner(staged, false)?;
        let out_delta = consolidator.finish()?;
        Ok(PreparedDistinctStep {
            spine_update,
            out_delta,
        })
    }

    pub fn apply_prepared(
        &mut self,
        step: PreparedDistinctStep,
    ) -> (SpineSnapshot, RetiredSpineResources) {
        let retired = self.spine.apply_prepared(step.spine_update);
        (step.out_delta, retired)
    }

    pub fn stats(&self) -> SpineStats {
        self.spine.stats()
    }

    pub fn flush_to_disk(&mut self, sync_data: bool) -> Result<()> {
        let _ = self.spine.flush_all_to_disk(sync_data)?;
        Ok(())
    }
}
