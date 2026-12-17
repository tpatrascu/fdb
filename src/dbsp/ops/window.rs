//! Out-of-core spine-backed incremental SQL `WINDOW` operator (`SpineWindowOp`).
//!
//! Stores input rows in a [`ColumnarSpine`] keyed by
//! `encoded_partition_key || encoded_order_key || full_row_tiebreaker` with
//! [`BloomKeyExtractor::SortPrefix`] on the partition key. On each delta, enumerates only the
//! touched partitions in key order, evaluates old and new partition states through the shared
//! OLAP [`WindowPartition`] / [`WindowPartitionEvaluator`] (spilling oversized partitions
//! automatically), and consolidates `new - old` via [`DeltaConsolidator`].

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::Int64Array;
use arrow_schema::SchemaRef;

use crate::cdc::codec::EncodedKeys;
use crate::dbsp::ops::{PositiveWeightExpander, SpineFactory, with_uniform_weight};
use crate::error::{Error, Result};
use crate::exec::AtomicExecutionStats;
use crate::exec::batch::{ExecBatch, PrepareStage, StagedBatch};
use crate::exec::pipeline::ExecContext;
use crate::exec::pipeline::sort::{SortKeySpec, encode_order_keys, encode_partition_keys};
use crate::exec::pipeline::window::{
    VecWindowFunc, WindowPartition, WindowPartitionEvaluator, validate_window_funcs,
};
use crate::exec::spill::{
    BloomKeyExtractor, ColumnarSpine, MemoryPressure, MemoryReservation, PreparedSpineUpdate,
    ReservationKind, RetiredSpineResources, SortKeyDir, SpineKeySpec, SpineSnapshot, SpineStats,
};
use crate::exec::vec_expr::VecExpr;
use crate::index::key::{encode_row_key_columns, encode_value_ordered};
use crate::types::{DataType, Value};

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
    order_by: Vec<SortKeySpec>,
    funcs: Vec<VecWindowFunc>,
    bloom_extractor: BloomKeyExtractor,
    spine: ColumnarSpine,
    /// Runs once at the start of the next partition replay (`eval_partition_snapshot`), before
    /// the replay's first cancellation check.
    #[cfg(test)]
    test_replay_hook: std::sync::Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl SpineWindowOp {
    pub fn new(
        input_schema: SchemaRef,
        output_schema: SchemaRef,
        partition_by: Vec<VecExpr>,
        order_by: Vec<SortKeySpec>,
        funcs: Vec<VecWindowFunc>,
        factory: &SpineFactory,
    ) -> Result<Self> {
        validate_window_funcs(&input_schema, &output_schema, &funcs)?;

        let bloom_extractor = if partition_by.is_empty() {
            BloomKeyExtractor::FullKey
        } else {
            BloomKeyExtractor::SortPrefix(vec![(DataType::VarBytes, SortKeyDir::asc())])
        };

        let mut sort_dirs = Vec::new();
        if !partition_by.is_empty() {
            sort_dirs.push(SortKeyDir::asc());
        }
        for ob in &order_by {
            sort_dirs.push(SortKeyDir {
                asc: ob.asc,
                nulls_first: ob.nulls_first,
            });
        }
        let key_spec = SpineKeySpec::External {
            sort_dirs,
            bloom_extractor: bloom_extractor.clone(),
        };
        let spine = factory.create_spine(Arc::clone(&input_schema), key_spec)?;

        Ok(Self {
            input_schema,
            output_schema,
            partition_by,
            order_by,
            funcs,
            bloom_extractor,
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
                encode_value_ordered(&Value::VarBytes(pks[row].clone()), true, false, &mut buf);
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

    fn eval_partition_snapshot(
        &self,
        snap: &SpineSnapshot,
        part_prefix: &[u8],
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
            let mut iter = if part_prefix.is_empty() {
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
                        has_rows = true;
                        win_part.push(chunk, &ctx)?;
                    }
                }
            }
        }
        if !has_rows {
            return Ok(());
        }

        let eval = WindowPartitionEvaluator {
            input_schema: &self.input_schema,
            output_schema: &self.output_schema,
            order_by: &self.order_by,
            funcs: &self.funcs,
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

    pub fn prepare_step(
        &self,
        delta: &SpineSnapshot,
        factory: &SpineFactory,
    ) -> Result<PreparedWindowStep> {
        self.prepare_step_cancellable(delta, factory, &AtomicBool::new(false))
    }

    /// [`Self::prepare_step`] whose partition enumeration and replays poll `cancelled`,
    /// returning [`Error::Cancelled`] once it is set.
    pub fn prepare_step_cancellable(
        &self,
        delta: &SpineSnapshot,
        factory: &SpineFactory,
        cancelled: &AtomicBool,
    ) -> Result<PreparedWindowStep> {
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
        if self.partition_by.is_empty() {
            drop(staged_delta_snap);
            // Single global partition.
            self.eval_partition_snapshot(
                &old_snap,
                &[],
                -1,
                factory,
                &mut consolidator,
                cancelled,
            )?;
            self.eval_partition_snapshot(&new_snap, &[], 1, factory, &mut consolidator, cancelled)?;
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
                        let prefix = self.bloom_extractor.extract_prefix(enc_keys.key_at(row))?;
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
                        -1,
                        factory,
                        &mut consolidator,
                        cancelled,
                    )?;
                    self.eval_partition_snapshot(
                        &new_snap,
                        &owned_prefix,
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
