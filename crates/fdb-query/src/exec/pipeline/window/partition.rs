use super::*;

pub(crate) struct WindowPartition {
    batches: Vec<StagedBatch>,
    staged_bytes: usize,
    template: MemoryReservation,
    /// Spill runs with their protected write workspace, funded before any slice is staged.
    spill: SequentialSpillRuns,
    /// Whether staged slices have moved to `spill`; later slices follow them (FIFO).
    spilling: bool,
    cap: usize,
}

impl WindowPartition {
    pub(crate) fn new(ctx: &ExecContext<'_>) -> Self {
        Self {
            batches: Vec::new(),
            staged_bytes: 0,
            template: ctx.reserve_memory("window_part"),
            spill: SequentialSpillRuns::default(),
            spilling: false,
            cap: (ctx.memory_manager().spill_trigger_bytes() / 2).max(64 * 1024),
        }
    }

    pub(crate) fn spill_before_read(
        &mut self,
        read_headroom: usize,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        // Staged slices can pin more spill backing storage than their visible sizes.
        if !self.batches.is_empty() && self.template.available_bytes() < read_headroom {
            self.spill_staged(ctx)?;
        }
        Ok(())
    }

    pub(crate) fn push(&mut self, mut slice: ExecBatch, ctx: &ExecContext<'_>) -> Result<()> {
        if slice.is_empty() {
            return Ok(());
        }
        // Mandatory: fund the write workspace for `slice` before retaining it. If staged
        // slices hold the memory it needs, flush them under the workspace already held.
        if !self.spill.ensure_for(&slice, ctx)? {
            if !self.batches.is_empty() {
                self.spill_staged(ctx)?;
            }
            if !self.spill.ensure_for(&slice, ctx)? {
                return Err(self.spill.refusal(&slice, ctx));
            }
        }
        if !self.spilling {
            match StagedBatch::prepare(
                slice,
                &self.template,
                self.staged_bytes,
                Some(self.cap.saturating_sub(1)),
            )? {
                PrepareStage::Ready {
                    staged,
                    pressure: MemoryPressure::Ok,
                } => {
                    self.staged_bytes = self.staged_bytes.saturating_add(staged.reserved_bytes());
                    self.batches.push(staged);
                    return Ok(());
                }
                PrepareStage::Ready {
                    staged,
                    pressure: MemoryPressure::ShouldSpill,
                } => {
                    self.staged_bytes = self.staged_bytes.saturating_add(staged.reserved_bytes());
                    self.batches.push(staged);
                    self.spill_staged(ctx)?;
                    return Ok(());
                }
                PrepareStage::NeedCapacity { batch, .. } => {
                    // The upstream owner keeps its charge while the slice is written.
                    slice = batch;
                }
            }
        }
        self.spill_staged(ctx)?;
        self.spill.append(&slice, "window_run_index", ctx)
    }

    fn spill_staged(&mut self, ctx: &ExecContext<'_>) -> Result<()> {
        self.spilling = true;
        for existing in self.batches.drain(..) {
            self.spill
                .append(existing.batch(), "window_run_index", ctx)?;
            // Drops payload and its exact per-batch reservation together (`F-004`).
            drop(existing);
        }
        self.staged_bytes = 0;
        Ok(())
    }

    pub(crate) fn emit_with(
        &mut self,
        eval: &WindowPartitionEvaluator<'_>,
        ctx: &ExecContext<'_>,
        emit: &mut impl FnMut(ExecBatch) -> Result<()>,
    ) -> Result<()> {
        if !self.spilling && !self.batches.is_empty() {
            match eval.prepare_ram_window_staged(&self.batches, true, &[], ctx) {
                Ok((batch, memory)) => {
                    self.batches.clear();
                    self.staged_bytes = 0;
                    // Nothing is left to spill: release the protected write workspace.
                    self.spill = SequentialSpillRuns::default();
                    return eval.emit_ram_window(batch, memory, ctx, emit);
                }
                Err(Error::MemoryLimitExceeded { .. }) => {
                    self.spill_staged(ctx)?;
                }
                Err(error) => return Err(error),
            }
        }
        let spill = std::mem::take(&mut self.spill);
        if self.spilling {
            self.spilling = false;
            let readers = spill.finish(ctx)?;
            eval.eval_and_emit_spilled_partition(&readers, ctx, emit)
        } else {
            Ok(())
        }
    }

    pub(super) fn emit(&mut self, sink: &WindowSink, ctx: &ExecContext<'_>) -> Result<()> {
        self.emit_with(&sink.evaluator(), ctx, &mut |out| {
            sink.output.push_batch_checked(out, ctx)
        })
    }
}

pub(super) fn compute_single_partition_peers(
    sorted_batch: &RecordBatch,
    order_by: &[SortKeySpec],
    ctx: &ExecContext<'_>,
) -> Result<(Vec<usize>, Vec<usize>, Vec<i64>)> {
    let n = sorted_batch.num_rows();
    if order_by.is_empty() {
        return Ok((vec![0; n], vec![n.saturating_sub(1); n], vec![1; n]));
    }
    let mut peer_start = vec![0usize; n];
    let mut peer_end = vec![0usize; n];
    let mut dense_ranks = vec![1i64; n];
    let mut keys_memory = ctx.reserve_memory("window_in_memory_peer_keys");
    let ord_keys = encode_order_keys(sorted_batch, order_by, ctx.params, Some(&mut keys_memory))?;
    let mut g_start = 0usize;
    let mut d_rank = 1i64;
    let mut poller = Poller::default();
    for pos in 0..n {
        poller.spend(16)?;
        if pos > 0 && ord_keys.key_at(pos - 1) != ord_keys.key_at(pos) {
            peer_end[g_start..pos].fill(pos - 1);
            g_start = pos;
            d_rank += 1;
        }
        peer_start[pos] = g_start;
        dense_ranks[pos] = d_rank;
    }
    peer_end[g_start..n].fill(n.saturating_sub(1));
    Ok((peer_start, peer_end, dense_ranks))
}
