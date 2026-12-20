//! Out-of-core spine-backed incremental SQL `WINDOW` operator (`SpineWindowOp`).
//!
//! Stores input rows in a [`ColumnarSpine`] keyed by
//! `encoded_partition_key || encoded_order_key || full_row_tiebreaker` with
//! [`crate::exec::spill::BloomKeyExtractor::SortPrefix`] on the partition key. On each delta, enumerates only the
//! touched partitions in key order, evaluates old and new partition states through the shared
//! OLAP [`WindowPartition`] / [`WindowPartitionEvaluator`] (spilling oversized partitions
//! automatically), and consolidates `new - old` via [`DeltaConsolidator`].

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::Int64Array;
use arrow_schema::SchemaRef;

use crate::cdc::codec::EncodedKeys;
use crate::dbsp::ops::{
    PositiveWeightExpander, SlotRole, SpineFactory, StateSlots, with_uniform_weight,
};
use crate::error::{Error, Result};
use crate::exec::AtomicExecutionStats;
use crate::exec::batch::{ExecBatch, PrepareStage, StagedBatch};
use crate::exec::keys::{
    EncodedKeyRange, OrderedPrefix, encode_temporal_bounds, encode_temporal_null_range,
};
use crate::exec::pipeline::window::range::coordinate;
use crate::types::{DataType, Value};

/// Endpoints in ascending sort coordinates (negated for DESC).
struct ReplaySpan {
    prefix: Vec<u8>,
    centers: Option<(i128, i128)>,
}

impl ReplaySpan {
    fn context(&self, order: &SortKeySpec, low: i128, high: i128) -> Result<EncodedKeyRange> {
        let dir = SortKeyDir {
            asc: order.asc,
            nulls_first: order.nulls_first,
        };
        let Some((a, b)) = self.centers else {
            return Ok(encode_temporal_null_range(&self.prefix, dir, false));
        };
        let (a, b) = if order.asc {
            (a + low, b + high)
        } else {
            (-b - high, -a - low)
        };
        let val = |v: i128| match order.expr.runtime_type() {
            Some(DataType::Int32) => {
                Value::Int32(v.clamp(i32::MIN as i128, i32::MAX as i128) as i32)
            }
            Some(DataType::UInt64) => Value::UInt64(v.clamp(0, u64::MAX as i128) as u64),
            Some(DataType::Timestamp) => {
                Value::Timestamp(v.clamp(i64::MIN as i128, i64::MAX as i128) as i64)
            }
            _ => Value::Int64(v.clamp(i64::MIN as i128, i64::MAX as i128) as i64),
        };
        encode_temporal_bounds(
            &self.prefix,
            dir,
            Some((&val(a), true)),
            Some((&val(b), true)),
            false,
        )
        .ok_or_else(|| Error::InvalidSchema("invalid context range".into()))
    }
}
use crate::exec::pipeline::ExecContext;
use crate::exec::pipeline::sort::{SortKeySpec, encode_order_keys, encode_partition_keys};
use crate::exec::pipeline::window::{
    VecWindowFunc, WindowPartition, WindowPartitionEvaluator, validate_window_funcs,
};
use crate::exec::spill::{
    ColumnarSpine, MemoryPressure, MemoryReservation, PreparedSpineUpdate, ReservationKind,
    RetiredSpineResources, SortKeyDir, SpineSnapshot, SpineStats,
};
use crate::exec::vec_expr::VecExpr;
use crate::index::key::encode_row_key_columns;

pub struct PreparedWindowStep {
    spine_update: PreparedSpineUpdate,
    out_delta: SpineSnapshot,
}

impl PreparedWindowStep {
    #[inline]
    pub fn out_delta(&self) -> &SpineSnapshot {
        &self.out_delta
    }

    #[inline]
    pub fn added_compactions(&self) -> u64 {
        self.spine_update.added_compactions()
    }
}

pub struct SpineWindowOp {
    input_schema: SchemaRef,
    output_schema: SchemaRef,
    partition_by: Vec<VecExpr>,
    pub(crate) order_by: Vec<SortKeySpec>,
    pub(crate) funcs: Vec<VecWindowFunc>,
    pub(crate) prefix: OrderedPrefix,
    spine: ColumnarSpine,
    /// Runs once at the start of the next partition replay (`eval_partition_snapshot`), before
    /// the replay's first cancellation check.
    #[cfg(test)]
    test_replay_hook: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl StateSlots for SpineWindowOp {
    fn slots(&self) -> Vec<(SlotRole, Option<u32>, &ColumnarSpine)> {
        vec![(SlotRole::Window, None, &self.spine)]
    }

    fn slots_mut(&mut self) -> Vec<(SlotRole, Option<u32>, &mut ColumnarSpine)> {
        vec![(SlotRole::Window, None, &mut self.spine)]
    }
}

impl SpineWindowOp {
    pub(crate) fn new(
        input_schema: SchemaRef,
        output_schema: SchemaRef,
        partition_by: Vec<VecExpr>,
        order_by: Vec<SortKeySpec>,
        funcs: Vec<VecWindowFunc>,
        factory: &SpineFactory,
    ) -> Result<Self> {
        validate_window_funcs(&input_schema, &output_schema, &funcs, &order_by)?;

        let prefix = OrderedPrefix::partition(&partition_by, &[]);
        let key_spec = prefix.spine(order_by.iter().map(|ob| SortKeyDir {
            asc: ob.asc,
            nulls_first: ob.nulls_first,
        }));
        let spine = factory.create_spine(Arc::clone(&input_schema), key_spec)?;

        Ok(Self {
            input_schema,
            output_schema,
            partition_by,
            order_by,
            funcs,
            prefix,
            spine,
            #[cfg(test)]
            test_replay_hook: std::sync::Mutex::new(None),
        })
    }

    #[cfg(test)]
    pub(crate) fn set_test_replay_hook(&self, hook: Box<dyn FnOnce() + Send>) {
        *self.test_replay_hook.lock().unwrap() = Some(hook);
    }

    fn encode_window_keys(&self, eb: &ExecBatch) -> Result<Option<(ExecBatch, EncodedKeys)>> {
        let n = eb.num_rows();
        if n == 0 {
            return Ok(None);
        }
        let part_keys = if self.partition_by.is_empty() {
            None
        } else {
            Some(encode_partition_keys(
                &eb.batch,
                &self.partition_by,
                &[],
                None,
            )?)
        };
        let order_keys = if self.order_by.is_empty() {
            None
        } else {
            Some(encode_order_keys(&eb.batch, &self.order_by, &[], None)?)
        };
        let row_ties = encode_row_key_columns(&eb.batch)?;

        let mut full_keys = Vec::with_capacity(n);
        for (row, tie) in row_ties.iter().enumerate().take(n) {
            let mut buf = Vec::with_capacity(tie.len() + 32);
            if let Some(ref pks) = part_keys {
                buf.extend_from_slice(&pks[row]);
            }
            if let Some(ref oks) = order_keys {
                buf.extend_from_slice(&oks[row]);
            }
            buf.extend_from_slice(tie);
            full_keys.push(buf);
        }
        let enc = EncodedKeys::from_row_keys(&full_keys)?;
        Ok(Some((eb.clone(), enc)))
    }

    /// Union of all local dependencies, including the center itself.
    pub(crate) fn influence(&self) -> Option<(i128, i128)> {
        use crate::sql::binder::{WindowFrameUnits, WindowFuncKind::*};
        if !self.funcs.iter().any(|f| f.frame.has_range_offset()) {
            return None;
        }
        let (mut lo, mut hi) = (0, 0);
        for f in &self.funcs {
            if f.frame.units == WindowFrameUnits::Rows
                || matches!(f.func, RowNumber | Rank | DenseRank | Lag | Lead)
            {
                return None;
            }
            let (a, b) = (f.frame.start.distance()?, f.frame.end.distance()?);
            if a <= b {
                lo = lo.min(a);
                hi = hi.max(b);
            }
        }
        Some((lo, hi))
    }

    #[allow(clippy::too_many_arguments)]
    fn eval_partition_snapshot(
        &self,
        snap: &SpineSnapshot,
        part_prefix: &[u8],
        span: Option<&ReplaySpan>,
        sign: i64,
        factory: &SpineFactory,
        consolidator: &mut crate::dbsp::ops::DeltaConsolidator,
        cancelled: &AtomicBool,
    ) -> Result<()> {
        #[cfg(test)]
        {
            let hook = self.test_replay_hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        if cancelled.load(Ordering::Acquire) {
            return Err(Error::Cancelled);
        }
        if snap.is_physically_empty() {
            return Ok(());
        }
        let stats = AtomicExecutionStats::default();
        let exec_cfg = factory.exec_config();
        let ctx = ExecContext::for_spill_eval(
            &exec_cfg,
            &stats,
            cancelled,
            Arc::clone(&factory.memory),
            Arc::clone(&factory.spill),
        );

        let mut win_part = WindowPartition::new(&ctx);
        let mut has_rows = false;
        let mut first = 0usize;
        let mut last = 0usize;
        let mut count = 0usize;
        let run_read_bytes: usize = snap
            .runs()
            .iter()
            .filter_map(|r| match r {
                crate::exec::spill::SpineRun::OnDisk(reader) => {
                    Some(reader.max_retained_block_read_bytes())
                }
                crate::exec::spill::SpineRun::InMemory(_) => None,
            })
            .fold(0usize, usize::saturating_add);
        let read_headroom = run_read_bytes
            .saturating_add((factory.memory.limit_bytes() / 8).clamp(32 * 1024, 256 * 1024))
            .min(factory.memory.limit_bytes() / 2);
        let exp_chunk_bytes = (factory.memory.limit_bytes() / 8)
            .clamp(8 * 1024, 128 * 1024)
            .min((factory.memory.limit_bytes() / 4).max(1));
        {
            let mut iter = if let Some(span) = span {
                let (lo, hi) = self.influence().unwrap();
                let range = span.context(&self.order_by[0], lo, hi)?;
                snap.seek_range_iter(&range.lo, range.hi.as_deref(), cancelled)?
            } else if part_prefix.is_empty() {
                snap.scan_all(cancelled)?
            } else {
                snap.seek_prefix_iter(part_prefix, cancelled)?
            };
            loop {
                win_part.spill_before_read(read_headroom, &ctx)?;
                let Some(eb) = iter.next_payload_batch()? else {
                    break;
                };
                let mut exp = PositiveWeightExpander::new(
                    eb,
                    factory.target_batch_size,
                    exp_chunk_bytes,
                    factory.memory.reserve_with_kind(
                        "dbsp_window_expander",
                        ReservationKind::Spine,
                        None,
                    ),
                );
                loop {
                    win_part.spill_before_read(exp_chunk_bytes, &ctx)?;
                    let Some(chunk) = exp.next_chunk()? else {
                        break;
                    };
                    if !chunk.is_empty() {
                        if let Some(span) = span {
                            let order = &self.order_by[0];
                            let col = order.expr.eval(&chunk.batch, &[])?;
                            for row in 0..chunk.num_rows() {
                                let v = coordinate(col.value_at(row)?, order.asc)?;
                                if match (v, span.centers) {
                                    (None, None) => true,
                                    (Some(v), Some((a, b))) => a <= v && v <= b,
                                    _ => false,
                                } {
                                    if last == 0 {
                                        first = count;
                                    }
                                    last = count + 1;
                                }
                                count += 1;
                            }
                        }
                        has_rows = true;

                        #[cfg(test)]
                        crate::exec::profile::count("window_replayed_rows", chunk.num_rows());
                        win_part.push(chunk, &ctx)?;
                    }
                }
            }
        }
        if !has_rows || (span.is_some() && last == 0) {
            return Ok(());
        }

        let eval = WindowPartitionEvaluator {
            input_schema: &self.input_schema,
            output_schema: &self.output_schema,
            order_by: &self.order_by,
            funcs: &self.funcs,
            centers: span.map(|_| first..last),
        };
        let flush_bytes_cap = (factory.memory.limit_bytes() / 16)
            .clamp(16 * 1024, 128 * 1024)
            .min((factory.memory.limit_bytes() / 4).max(1));
        // Window outputs waiting to be weighted and consolidated, each with its exact
        // reservation (`F-006`).
        let mut pending: Vec<StagedBatch> = Vec::new();
        let mut pending_rows = 0usize;
        let mut pending_bytes = 0usize;
        let pending_template =
            factory
                .memory
                .reserve_with_kind("dbsp_window_pending", ReservationKind::Spine, None);
        let _scope = crate::exec::spill::workspace::admission_scope("dbsp_window", "output");
        let weight_workspace =
            std::cell::RefCell::new(crate::exec::spill::workspace::SpillWorkspace::new(
                &pending_template,
                "dbsp_window_weight_workspace",
            ));
        let schema = &self.output_schema;
        // Admit the uniform weight column for `rows` rows.
        let admit_weights = |rows: usize| -> Result<MemoryReservation> {
            let mut res = pending_template.sibling("dbsp_window_weights");
            res.try_grow(rows.saturating_mul(size_of::<i64>()))?;
            Ok(res)
        };
        let push_weighted = |batch: ExecBatch,
                             consolidator: &mut crate::dbsp::ops::DeltaConsolidator|
         -> Result<()> {
            let n = batch.num_rows();
            let workspace = weight_workspace.borrow();
            let w_res = workspace.drain_for(&["dbsp_window_weights"], || admit_weights(n))?;
            let weighted = ExecBatch::from_parts(
                batch.batch,
                Some(Int64Array::from(vec![sign; n])),
                batch.ownership,
            );
            let res = consolidator.push_batch(&weighted);
            drop(weighted);
            drop(w_res);
            res
        };
        let flush_pending = |pending: &mut Vec<StagedBatch>,
                             rows: &mut usize,
                             bytes: &mut usize,
                             consolidator: &mut crate::dbsp::ops::DeltaConsolidator|
         -> Result<()> {
            let staged = std::mem::take(pending);
            let n = std::mem::take(rows);
            let held = std::mem::take(bytes);
            if staged.len() > 1 && !schema.fields().is_empty() {
                // Admit the concatenation and its weights next to the staged batches.
                let mut concat_res = pending_template.sibling("dbsp_window_concat");
                if concat_res
                    .try_grow_optional(held.saturating_add(n.saturating_mul(size_of::<i64>())))
                    .is_ok()
                {
                    let rbs: Vec<_> = staged.iter().map(|s| s.batch().batch.clone()).collect();
                    let c = arrow_select::concat::concat_batches(schema, rbs.iter())?;
                    drop(rbs);
                    drop(staged);
                    let combined = crate::exec::batch::compact_owned_byte_view_record_batch(c)?;
                    let weighted = with_uniform_weight(combined, sign)?;
                    concat_res.resize(crate::exec::spill::exec_batch_memory_bytes(&weighted))?;
                    let res = consolidator.push_batch(&weighted);
                    drop(weighted);
                    drop(concat_res);
                    return res;
                }
            }
            // Push each staged batch on its own, releasing it right after.
            for s in staged {
                push_weighted(s.into_charged_batch(), consolidator)?;
            }
            Ok(())
        };

        win_part.emit_with(&eval, &ctx, &mut |out_eb| {
            if out_eb.is_empty() {
                return Ok(());
            }
            let needed = out_eb.num_rows().saturating_mul(size_of::<i64>());
            let ensure_weights = || -> Result<bool> {
                let mut workspace = weight_workspace.borrow_mut();
                let target = needed.max(workspace.required_bytes());
                workspace.ensure(target)
            };
            if !ensure_weights()? {
                flush_pending(
                    &mut pending,
                    &mut pending_rows,
                    &mut pending_bytes,
                    consolidator,
                )?;
                if !ensure_weights()? {
                    return Err(Error::MemoryLimitExceeded {
                        requested: factory.memory.used_bytes().saturating_add(needed),
                        limit: factory.memory.limit_bytes(),
                    });
                }
            }
            let compacted = out_eb.compact_sparse_views()?;
            match StagedBatch::prepare(
                compacted,
                &pending_template,
                pending_bytes,
                Some(flush_bytes_cap),
            )? {
                PrepareStage::Ready { staged, pressure } => {
                    pending_rows += staged.num_rows();
                    pending_bytes += staged.reserved_bytes();
                    pending.push(staged);
                    if pending_rows >= factory.target_batch_size
                        || pending_bytes >= flush_bytes_cap
                        || pressure == MemoryPressure::ShouldSpill
                    {
                        flush_pending(
                            &mut pending,
                            &mut pending_rows,
                            &mut pending_bytes,
                            consolidator,
                        )?;
                    }
                }
                PrepareStage::NeedCapacity { batch, .. } => {
                    flush_pending(
                        &mut pending,
                        &mut pending_rows,
                        &mut pending_bytes,
                        consolidator,
                    )?;
                    push_weighted(batch, consolidator)?;
                }
            }
            Ok(())
        })?;
        flush_pending(
            &mut pending,
            &mut pending_rows,
            &mut pending_bytes,
            consolidator,
        )
    }

    /// Prepare one step. Partition enumeration and replays poll the factory's cancellation
    /// token and return [`Error::Cancelled`] once it is set.
    pub fn prepare_step(
        &self,
        delta: &SpineSnapshot,
        factory: &SpineFactory,
    ) -> Result<PreparedWindowStep> {
        let cancelled = factory.cancelled();
        if delta.is_physically_empty() {
            return Ok(PreparedWindowStep {
                spine_update: self
                    .spine
                    .prepare_delta(&ExecBatch::empty(Arc::clone(&self.input_schema)))?,
                out_delta: factory.empty_snapshot(Arc::clone(&self.output_schema)),
            });
        }

        let (staged_runs, staged_delta_snap) = self
            .spine
            .stage_snapshot_with_keys(delta, |eb| self.encode_window_keys(eb))?;
        let old_snap = self.spine.snapshot();
        let spine_update = self
            .spine
            .prepare_from_staged_runs_inner(staged_runs, true)?;
        let new_snap = spine_update.snapshot();

        if staged_delta_snap.is_physically_empty() {
            return Ok(PreparedWindowStep {
                spine_update,
                out_delta: factory.empty_snapshot(Arc::clone(&self.output_schema)),
            });
        }

        let mut consolidator = factory.create_temp_consolidator(Arc::clone(&self.output_schema));
        if let Some((low, high)) = self.influence() {
            let order = &self.order_by[0];
            let mut changes = staged_delta_snap.scan_all(cancelled)?;
            let mut active: Option<ReplaySpan> = None;
            let mut held = factory.memory.reserve_with_kind(
                "window_replay_span",
                ReservationKind::Spine,
                None,
            );
            let mut replay = |span: &ReplaySpan| -> Result<()> {
                for (snap, sign) in [(&old_snap, -1), (&new_snap, 1)] {
                    self.eval_partition_snapshot(
                        snap,
                        &span.prefix,
                        Some(span),
                        sign,
                        factory,
                        &mut consolidator,
                        cancelled,
                    )?;
                }
                Ok(())
            };
            // Changes are already in partition and order sequence, so at most
            // one merged inverse interval is pending, even across run blocks.
            while let Some((batch, keys)) = changes.next_batch()? {
                let col = order.expr.eval(&batch.batch, &[])?;
                for row in 0..batch.num_rows() {
                    let prefix = self.prefix.extract(keys.key_at(row))?;
                    let centers =
                        coordinate(col.value_at(row)?, order.asc)?.map(|t| (t - high, t - low));
                    if let Some(prev) = active.as_mut()
                        && prev.prefix == prefix
                    {
                        match (&mut prev.centers, centers) {
                            (None, None) => continue,
                            (Some((_, end)), Some((a, b))) if a <= *end + 1 => {
                                *end = (*end).max(b);
                                continue;
                            }
                            _ => {}
                        }
                    }
                    if let Some(prev) = active.take() {
                        replay(&prev)?;
                    }
                    held.resize(prefix.len() + size_of::<ReplaySpan>())?;
                    active = Some(ReplaySpan {
                        prefix: prefix.to_vec(),
                        centers,
                    });
                }
            }
            drop(changes);
            if let Some(span) = active {
                replay(&span)?;
            }
        } else if self.partition_by.is_empty() {
            drop(staged_delta_snap);
            // Single global partition.
            self.eval_partition_snapshot(
                &old_snap,
                &[],
                None,
                -1,
                factory,
                &mut consolidator,
                cancelled,
            )?;
            self.eval_partition_snapshot(
                &new_snap,
                &[],
                None,
                1,
                factory,
                &mut consolidator,
                cancelled,
            )?;
        } else {
            // Collect distinct touched partition prefixes into a bounded ephemeral spine (or small
            // RAM vec) and drop `staged_delta_snap` / its scan cursor BEFORE evaluating partitions
            // so `WindowPartition` has full memory headroom.
            let part_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
                "part_prefix",
                arrow_schema::DataType::BinaryView,
                false,
            )]));
            let mut part_cons = factory.create_temp_consolidator(Arc::clone(&part_schema));
            let prefix_flush_cap = (factory.memory.limit_bytes() / 16)
                .clamp(16 * 1024, 128 * 1024)
                .min((factory.memory.limit_bytes() / 4).max(1));
            {
                let mut touched_iter = staged_delta_snap.scan_all(cancelled)?;
                let mut last_part_prefix: Option<Vec<u8>> = None;
                let mut batch_prefixes: Vec<Vec<u8>> = Vec::new();
                let mut batch_prefix_res = factory.memory.reserve_with_kind(
                    "dbsp_window_prefixes",
                    ReservationKind::Spine,
                    None,
                );
                let _scope =
                    crate::exec::spill::workspace::admission_scope("dbsp_window", "prefix");
                let mut previous_res = batch_prefix_res.sibling("dbsp_window_previous_prefix");
                while let Some((eb, enc_keys)) = touched_iter.next_batch()? {
                    for row in 0..eb.num_rows() {
                        let prefix = self.prefix.extract(enc_keys.key_at(row))?;
                        if last_part_prefix.as_deref() == Some(prefix) {
                            continue;
                        }
                        // The retained prefix and its Arrow/weight conversion.
                        let entry_bytes = prefix
                            .len()
                            .saturating_mul(2)
                            .saturating_add(size_of::<Vec<u8>>() + 96);
                        if !batch_prefixes.is_empty()
                            && batch_prefix_res.reserved().saturating_add(entry_bytes)
                                > prefix_flush_cap
                        {
                            push_prefix_batch(&part_schema, &batch_prefixes, &mut part_cons)?;
                            batch_prefixes.clear();
                            batch_prefix_res.release_all();
                        }
                        // On refusal flush and retry strictly; a refused prefix with nothing
                        // buffered fails before it is copied (`F-006`).
                        match batch_prefix_res.try_grow(entry_bytes) {
                            Ok(_) => {}
                            Err(Error::MemoryLimitExceeded { .. })
                                if !batch_prefixes.is_empty() =>
                            {
                                push_prefix_batch(&part_schema, &batch_prefixes, &mut part_cons)?;
                                batch_prefixes.clear();
                                batch_prefix_res.release_all();
                                batch_prefix_res.try_grow(entry_bytes)?;
                            }
                            Err(err) => return Err(err),
                        }
                        previous_res.try_grow(prefix.len())?;
                        let owned = prefix.to_vec();
                        last_part_prefix = Some(owned.clone());
                        previous_res.resize(prefix.len())?;
                        batch_prefixes.push(owned);
                        if batch_prefixes.len() >= factory.target_batch_size
                            || batch_prefix_res.reserved() >= prefix_flush_cap
                        {
                            push_prefix_batch(&part_schema, &batch_prefixes, &mut part_cons)?;
                            batch_prefixes.clear();
                            batch_prefix_res.release_all();
                        }
                    }
                }
                if !batch_prefixes.is_empty() {
                    push_prefix_batch(&part_schema, &batch_prefixes, &mut part_cons)?;
                    batch_prefixes.clear();
                    batch_prefix_res.release_all();
                }
            }
            drop(staged_delta_snap);

            let touched_parts_snap = part_cons.finish()?;
            let mut part_iter = touched_parts_snap.scan_all(cancelled)?;
            while let Some(peb) = part_iter.next_payload_batch()? {
                let col = peb
                    .batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<arrow_array::BinaryViewArray>()
                    .unwrap();
                // Replay one partition prefix at a time; the prefix batch keeps its own charge
                // and only the prefix being replayed is copied (and admitted) (`F-006`).
                let mut prefix_res = factory.memory.reserve_with_kind(
                    "dbsp_window_part_prefix",
                    ReservationKind::Spine,
                    None,
                );
                for r in 0..peb.num_rows() {
                    let value = col.value(r);
                    prefix_res.resize(value.len().saturating_add(size_of::<Vec<u8>>()))?;
                    let owned_prefix = value.to_vec();
                    self.eval_partition_snapshot(
                        &old_snap,
                        &owned_prefix,
                        None,
                        -1,
                        factory,
                        &mut consolidator,
                        cancelled,
                    )?;
                    self.eval_partition_snapshot(
                        &new_snap,
                        &owned_prefix,
                        None,
                        1,
                        factory,
                        &mut consolidator,
                        cancelled,
                    )?;
                }
                drop(prefix_res);
                drop(peb);
            }
        }

        let out_delta = consolidator.finish()?;
        Ok(PreparedWindowStep {
            spine_update,
            out_delta,
        })
    }

    pub fn apply_prepared(
        &mut self,
        step: PreparedWindowStep,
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

fn push_prefix_batch(
    schema: &SchemaRef,
    prefixes: &[Vec<u8>],
    cons: &mut crate::dbsp::ops::DeltaConsolidator,
) -> Result<()> {
    let mut b = arrow_array::builder::BinaryViewBuilder::with_capacity(prefixes.len());
    for p in prefixes {
        b.append_value(p);
    }
    let rb = arrow_array::RecordBatch::try_new(
        Arc::clone(schema),
        vec![Arc::new(b.finish()) as arrow_array::ArrayRef],
    )?;
    let eb = with_uniform_weight(rb, 1)?;
    cons.push_batch(&eb)
}
