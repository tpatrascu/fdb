//! Out-of-core spine-backed incremental `ORDER BY ... LIMIT K [OFFSET M]` operator (`SpineTopKOp`).
//!
//! Stores input rows in a [`ColumnarSpine`] ordered by `order_key || full_row_tiebreaker`.
//! On each step, streams `[offset, offset + limit)` positive-weight slices from the old and
//! post-update snapshots with opposite signs into a bounded [`DeltaConsolidator`].

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use arrow_array::Int64Array;
use arrow_schema::SchemaRef;

use crate::cdc::codec::EncodedKeys;
use crate::dbsp::ops::SpineFactory;
use crate::error::{Error, Result};
use crate::exec::batch::ExecBatch;
use crate::exec::pipeline::sort::{SortKeySpec, encode_order_keys};
use crate::exec::spill::{
    BloomKeyExtractor, ColumnarSpine, PreparedSpineUpdate, RetiredSpineResources, SortKeyDir,
    SpineKeySpec, SpineSnapshot, SpineStats,
};
use crate::index::key::encode_row_key_columns;

pub struct PreparedTopKStep {
    spine_update: PreparedSpineUpdate,
    out_delta: SpineSnapshot,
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
}

impl SpineTopKOp {
    pub fn new(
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

    pub fn prepare_step(
        &self,
        delta: &SpineSnapshot,
        factory: &SpineFactory,
    ) -> Result<PreparedTopKStep> {
        if delta.is_physically_empty() {
            return Ok(PreparedTopKStep {
                spine_update: self
                    .spine
                    .prepare_delta(&ExecBatch::empty(Arc::clone(&self.schema)))?,
                out_delta: factory.empty_snapshot(Arc::clone(&self.schema)),
            });
        }

        let (staged_runs, _) = self
            .spine
            .stage_snapshot_with_keys(delta, |eb| self.encode_topk_keys(eb))?;
        let old_snap = self.spine.snapshot();
        let spine_update = self
            .spine
            .prepare_from_staged_runs_inner(staged_runs, true)?;
        let new_snap = spine_update.snapshot();

        if self.limit == 0 {
            return Ok(PreparedTopKStep {
                spine_update,
                out_delta: factory.empty_snapshot(Arc::clone(&self.schema)),
            });
        }

        let cancelled = AtomicBool::new(false);
        let mut consolidator = factory.create_temp_consolidator(Arc::clone(&self.schema));

        // Retract old top-K slice `[offset, offset + limit)`.
        let mut old_iter = old_snap.positive_range_iter(self.offset, self.limit, &cancelled)?;
        while let Some((eb, _)) = old_iter.next_batch()? {
            if eb.is_empty() {
                continue;
            }
            let ws = eb.weights_slice();
            let neg_ws: Vec<i64> = (0..eb.num_rows())
                .map(|r| {
                    let w = ws.map_or(1i64, |s| s[r]);
                    w.checked_neg()
                        .ok_or_else(|| Error::SqlExec("TopK weight negation overflow".into()))
                })
                .collect::<Result<Vec<_>>>()?;
            let neg_eb = ExecBatch::with_weights(eb.batch, Int64Array::from(neg_ws))?;
            consolidator.push_batch(&neg_eb)?;
        }

        // Insert new top-K slice `[offset, offset + limit)`.
        let mut new_iter = new_snap.positive_range_iter(self.offset, self.limit, &cancelled)?;
        while let Some((eb, _)) = new_iter.next_batch()? {
            if eb.is_empty() {
                continue;
            }
            consolidator.push_batch(&eb)?;
        }

        let out_delta = consolidator.finish()?;
        Ok(PreparedTopKStep {
            spine_update,
            out_delta,
        })
    }

    pub fn apply_prepared(
        &mut self,
        step: PreparedTopKStep,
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
