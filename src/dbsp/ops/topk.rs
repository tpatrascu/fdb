//! Out-of-core spine-backed incremental `ORDER BY ... LIMIT K [OFFSET M]` operator (`SpineTopKOp`).
//!
//! Stores input rows in a [`ColumnarSpine`] ordered by `order_key || full_row_tiebreaker`.
//! On each step, streams `[offset, offset + limit)` positive-weight slices from the old and
//! post-update snapshots with opposite signs into a bounded [`DeltaConsolidator`]. A step whose
//! changes all sort after the last row of a full window skips both scans.

use std::sync::Arc;

use arrow_schema::SchemaRef;

use crate::dbsp::ops::{SlotRole, SpineFactory, StateSlots};
use crate::error::{Error, Result};
use crate::exec::batch::ExecBatch;
use crate::exec::block::EncodedKeys;
use crate::exec::pipeline::sort::{SortKeySpec, encode_order_keys};
use crate::exec::spill::{
    BloomKeyExtractor, ColumnarSpine, OwnedEncodedKeys, PreparedSpineUpdate, ReservationKind,
    RetiredSpineResources, SortKeyDir, SpineKeySpec, SpineRun, SpineSnapshot, SpineStats,
};
use crate::index::key::encode_row_key_columns;

pub struct PreparedTopKStep {
    spine_update: PreparedSpineUpdate,
    out_delta: SpineSnapshot,
    window_end: NextWindowEnd,
}

/// What a step does to [`SpineTopKOp::window_end`].
enum NextWindowEnd {
    Keep,
    Set(Option<OwnedEncodedKeys>),
}

impl PreparedTopKStep {
    #[inline]
    pub fn out_delta(&self) -> &SpineSnapshot {
        &self.out_delta
    }

    #[inline]
    pub fn added_compactions(&self) -> u64 {
        self.spine_update.added_compactions()
    }
}

pub struct SpineTopKOp {
    schema: SchemaRef,
    order_by: Vec<SortKeySpec>,
    limit: usize,
    offset: usize,
    spine: ColumnarSpine,
    /// The key of the last row in the window, if the window is full. `None` also means that no
    /// step has looked yet, as after a restart.
    window_end: Option<OwnedEncodedKeys>,
}

impl StateSlots for SpineTopKOp {
    fn slots(&self) -> Vec<(SlotRole, Option<u32>, &ColumnarSpine)> {
        vec![(SlotRole::TopK, None, &self.spine)]
    }

    fn slots_mut(&mut self) -> Vec<(SlotRole, Option<u32>, &mut ColumnarSpine)> {
        vec![(SlotRole::TopK, None, &mut self.spine)]
    }
}

impl SpineTopKOp {
    pub(crate) fn new(
        schema: SchemaRef,
        order_by: Vec<SortKeySpec>,
        limit: usize,
        offset: usize,
        factory: &SpineFactory,
    ) -> Self {
        let key_spec = if order_by.is_empty() {
            SpineKeySpec::FullRow
        } else {
            let dirs = order_by
                .iter()
                .map(|ob| SortKeyDir {
                    asc: ob.asc,
                    nulls_first: ob.nulls_first,
                })
                .collect();
            SpineKeySpec::External {
                sort_dirs: dirs,
                bloom_extractor: BloomKeyExtractor::FullKey,
            }
        };
        let mut spine = factory
            .create_spine(Arc::clone(&schema), key_spec)
            .expect("TopK SpineKeySpec is always valid");
        // TopK only scans sorted order from offset 0 (never point-looked-up), so skip Bloom RAM.
        spine.set_enable_bloom(false);
        Self {
            schema,
            order_by,
            limit,
            offset,
            spine,
            window_end: None,
        }
    }

    #[inline]
    pub fn limit(&self) -> usize {
        self.limit
    }

    #[inline]
    pub fn offset(&self) -> usize {
        self.offset
    }

    fn encode_topk_keys(&self, eb: &ExecBatch) -> Result<Option<(ExecBatch, EncodedKeys)>> {
        let n = eb.num_rows();
        if n == 0 {
            return Ok(None);
        }
        let row_ties = encode_row_key_columns(&eb.batch)?;
        if self.order_by.is_empty() {
            let enc = EncodedKeys::from_row_keys(&row_ties)?;
            return Ok(Some((eb.clone(), enc)));
        }
        let ord_keys = encode_order_keys(&eb.batch, &self.order_by, &[], None)?;
        let mut full_keys = Vec::with_capacity(n);
        for (ord, tie) in ord_keys.into_iter().zip(row_ties) {
            let mut buf = Vec::with_capacity(ord.len() + tie.len());
            buf.extend_from_slice(&ord);
            buf.extend_from_slice(&tie);
            full_keys.push(buf);
        }
        let enc = EncodedKeys::from_row_keys(&full_keys)?;
        Ok(Some((eb.clone(), enc)))
    }

    /// Whether `delta`, sorted runs in the key order of the spine, leaves the window alone.
    ///
    /// A change of the last row itself does not, because the window may hold only some of its
    /// copies.
    fn is_after_window(&self, delta: &[SpineRun]) -> bool {
        let Some(end) = &self.window_end else {
            return false;
        };
        delta
            .iter()
            .filter_map(SpineRun::min_key)
            .all(|key| key > end.key_at(0))
    }

    /// The key of the last row of `batch`. Knowing it only saves work, so it is `None` if there
    /// is no memory for it.
    fn last_key(
        &self,
        batch: &ExecBatch,
        factory: &SpineFactory,
    ) -> Result<Option<OwnedEncodedKeys>> {
        let last = batch.slice(batch.num_rows() - 1, 1);
        let Some((_, key)) = self.encode_topk_keys(&last)? else {
            return Ok(None);
        };
        let mut charge =
            factory
                .memory
                .reserve_with_kind("dbsp_topk_window_end", ReservationKind::Spine, None);
        match charge.try_grow(key.memory_bytes()) {
            Ok(_) => Ok(Some(OwnedEncodedKeys::with_reservation(key, charge))),
            Err(Error::MemoryLimitExceeded { .. }) => Ok(None),
            Err(err) => Err(err),
        }
    }

    pub fn prepare_step(
        &self,
        delta: &SpineSnapshot,
        factory: &SpineFactory,
    ) -> Result<PreparedTopKStep> {
        if self.limit == 0 || delta.is_physically_empty() {
            return Ok(PreparedTopKStep {
                spine_update: self
                    .spine
                    .prepare_delta(&ExecBatch::empty(Arc::clone(&self.schema)))?,
                out_delta: factory.empty_snapshot(Arc::clone(&self.schema)),
                window_end: NextWindowEnd::Keep,
            });
        }

        let (staged_runs, _) = self
            .spine
            .stage_snapshot_with_keys(delta, |eb| self.encode_topk_keys(eb))?;
        let unaffected = self.is_after_window(&staged_runs);
        let old_snap = self.spine.snapshot();
        let spine_update = self
            .spine
            .prepare_from_staged_runs_inner(staged_runs, true)?;
        if unaffected {
            return Ok(PreparedTopKStep {
                spine_update,
                out_delta: factory.empty_snapshot(Arc::clone(&self.schema)),
                window_end: NextWindowEnd::Keep,
            });
        }
        let new_snap = spine_update.snapshot();

        let cancelled = factory.cancelled();
        let mut consolidator = factory.create_temp_consolidator(Arc::clone(&self.schema));

        // Retract old top-K slice `[offset, offset + limit)`.
        let mut old_iter = old_snap.positive_range_iter(self.offset, self.limit, cancelled)?;
        while let Some(eb) = old_iter.next_payload_batch()? {
            if eb.is_empty() {
                continue;
            }
            // Admit the negated weights; the payload keeps its owner (`F-004`).
            let mut w_res =
                factory
                    .memory
                    .reserve_with_kind("dbsp_topk_negate", ReservationKind::Spine, None);
            w_res.try_grow(eb.num_rows().saturating_mul(size_of::<i64>()))?;
            let neg_eb = eb.negate_owned_with_reservation(Some(w_res))?;
            consolidator.push_batch(&neg_eb)?;
        }

        // Insert new top-K slice `[offset, offset + limit)`.
        let mut new_iter = new_snap.positive_range_iter(self.offset, self.limit, cancelled)?;
        let mut window_end = None;
        while let Some(eb) = new_iter.next_payload_batch()? {
            if eb.is_empty() {
                continue;
            }
            consolidator.push_batch(&eb)?;
            if new_iter.is_complete() {
                window_end = self.last_key(&eb, factory)?;
            }
        }

        let out_delta = consolidator.finish()?;
        Ok(PreparedTopKStep {
            spine_update,
            out_delta,
            window_end: NextWindowEnd::Set(window_end),
        })
    }

    pub fn apply_prepared(
        &mut self,
        step: PreparedTopKStep,
    ) -> (SpineSnapshot, RetiredSpineResources) {
        if let NextWindowEnd::Set(end) = step.window_end {
            self.window_end = end;
        }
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

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};

    use super::*;
    use crate::exec::spill::{MemoryManager, SpillManager};
    use crate::exec::vec_expr::VecExpr;
    use crate::types::DataType;

    fn factory() -> SpineFactory {
        let memory = Arc::new(MemoryManager::new(8 << 20, 0.75));
        SpineFactory::ephemeral(
            memory,
            Arc::new(SpillManager::ephemeral()),
            1 << 20,
            64,
            None,
        )
    }

    fn top(factory: &SpineFactory, limit: usize, offset: usize) -> SpineTopKOp {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "n",
            ArrowDataType::Int64,
            true,
        )]));
        let order_by = vec![SortKeySpec {
            expr: VecExpr::Column {
                index: 0,
                name: "n".into(),
                data_type: DataType::Int64,
            },
            asc: true,
            nulls_first: false,
        }];
        SpineTopKOp::new(schema, order_by, limit, offset, factory)
    }

    /// Prepare the changes `(value, weight)`. Returns the step, its output and whether it scanned.
    fn prepare(
        op: &SpineTopKOp,
        factory: &SpineFactory,
        changes: &[(i64, i64)],
    ) -> (PreparedTopKStep, Vec<(i64, i64)>, bool) {
        let values = Int64Array::from_iter_values(changes.iter().map(|c| c.0));
        let weights = Int64Array::from_iter_values(changes.iter().map(|c| c.1));
        let batch = RecordBatch::try_new(Arc::clone(&op.schema), vec![Arc::new(values)]).unwrap();
        let mut delta = factory.create_temp_consolidator(Arc::clone(&op.schema));
        delta
            .push_batch(&ExecBatch::with_weights(batch, weights).unwrap())
            .unwrap();
        let step = op.prepare_step(&delta.finish().unwrap(), factory).unwrap();
        let mut out = Vec::new();
        let cancelled = AtomicBool::new(false);
        let mut scan = step.out_delta.scan_all(&cancelled).unwrap();
        while let Some(batch) = scan.next_payload_batch().unwrap() {
            let values = batch.batch.column(0).as_any().downcast_ref::<Int64Array>();
            let weights = batch.weights_slice();
            for (i, value) in values.unwrap().values().iter().enumerate() {
                out.push((*value, weights.map_or(1, |w| w[i])));
            }
        }
        let scanned = matches!(step.window_end, NextWindowEnd::Set(_));
        (step, out, scanned)
    }

    #[test]
    fn only_changes_after_a_full_window_skip_the_scans() {
        let factory = factory();
        let mut op = top(&factory, 2, 1);
        for (changes, output, scans) in [
            // Not full: any row can move into the window.
            (&[(10, 1), (20, 1)][..], &[(20, 1)][..], true),
            (&[(50, 1)], &[(50, 1)], true),
            // Rows 10, 20, 50 and a window that ends with 50.
            (&[(60, 1)], &[], false),
            (&[(60, -1), (70, 5)], &[], false),
            // A second copy of the last row is no change, but taking the first one away is.
            (&[(50, 1)], &[], true),
            (&[(50, -2)], &[(50, -1), (70, 1)], true),
            // One change inside is enough.
            (&[(30, 1), (90, 1)], &[(30, 1), (70, -1)], true),
            // Now 30 is the last one.
            (&[(40, 1)], &[], false),
            (&[(10, -1)], &[(20, -1), (40, 1)], true),
            // Back to a window that is not full.
            (&[(40, -1), (70, -5), (90, -1)], &[(40, -1)], true),
            (&[(80, 1)], &[(80, 1)], true),
        ] {
            let (step, out, scanned) = prepare(&op, &factory, changes);
            assert_eq!((&out[..], scanned), (output, scans), "{changes:?}");
            op.apply_prepared(step);
        }
        drop(op);
        assert_eq!(factory.memory.used_bytes(), 0);
    }

    #[test]
    fn a_step_that_is_not_applied_does_not_move_the_window() {
        let factory = factory();
        let mut op = top(&factory, 2, 0);
        let (step, ..) = prepare(&op, &factory, &[(10, 1), (20, 1), (30, 1)]);
        op.apply_prepared(step);
        // The commit fails, so the window still ends with 20 and not with 10.
        drop(prepare(&op, &factory, &[(5, 1)]));
        let (_, out, scanned) = prepare(&op, &factory, &[(15, 1)]);
        assert_eq!((out, scanned), (vec![(15, 1), (20, -1)], true));
    }
}
