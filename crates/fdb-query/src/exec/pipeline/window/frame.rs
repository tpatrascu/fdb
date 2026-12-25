//! Replay for monotone frame endpoints outside the running and bounded ROWS paths.
use super::*;

/// A positional cursor over admitted spill blocks replaces an N-row delay
/// queue. Only rows in an actual frame are evaluated, even for huge offsets.
pub(super) struct ReplayFrame {
    acc: StreamAggAcc,
    cursor: usize,
    end: usize,
    initialized: bool,
    extrema: Option<Box<SuffixExtrema>>,
    memory: MemoryReservation,
}

impl ReplayFrame {
    pub(super) fn new(acc: StreamAggAcc, ctx: &ExecContext<'_>) -> Self {
        Self {
            acc,
            cursor: 0,
            end: 0,
            initialized: false,
            extrema: None,
            memory: ctx.reserve_memory("window_frame_state"),
        }
    }

    fn reduce(
        &mut self,
        wf: &VecWindowFunc,
        range: std::ops::Range<usize>,
        sign: i64,
        replay: &mut SpilledWindowRows<'_>,
        ctx: &ExecContext<'_>,
    ) -> Result<()> {
        let mut start = range.start;
        while start < range.end {
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let (batch, local) = replay.block_at(start, ctx)?;
            let n = (range.end - start).min(batch.num_rows() - local);
            let slice = batch.slice(local, n);
            let cv = eval_window_aggregate_arg(wf, &slice, ctx.params)?;
            let mut work = ctx.reserve_memory("window_replay_arg");
            work.try_grow(super::super::sort::owned_column_bytes(&cv, &slice))?;
            for i in 0..n {
                self.acc.apply(cv.value_at(i)?, wf.output_type, sign)?;
            }
            self.memory.resize(self.acc.payload_bytes())?;
            start += n;
        }
        Ok(())
    }

    /// First and last row of the frame of row `pos`, or `None` if it is empty.
    fn bounds(
        wf: &VecWindowFunc,
        pos: usize,
        replay: &SpilledWindowRows<'_>,
    ) -> Option<(usize, usize)> {
        if wf.frame.has_range_offset() {
            replay.ranges[&wf.frame].1.bounds
        } else {
            resolve_frame_bounds(
                wf.frame,
                pos,
                replay.len,
                replay.peer.start,
                replay.peer.end.saturating_sub(1),
            )
        }
    }

    fn value(
        &mut self,
        wf: &VecWindowFunc,
        pos: usize,
        replay: &mut SpilledWindowRows<'_>,
        ctx: &ExecContext<'_>,
    ) -> Result<Value> {
        use WindowFrameBoundSpec::*;
        use WindowFuncKind::*;
        let Some((lo, hi)) = Self::bounds(wf, pos, replay) else {
            return Ok(if matches!(wf.func, CountStar | Count) {
                Value::Int64(0)
            } else {
                Value::Null
            });
        };
        match wf.func {
            CountStar => return Ok(Value::Int64((hi - lo + 1) as i64)),
            FirstValue | LastValue => {
                let target = if wf.func == FirstValue { lo } else { hi };
                let (batch, row) = replay.block_at(target, ctx)?;
                return eval_window_row(wf, batch, row, ctx.params);
            }
            Min | Max
                if wf.frame.start != UnboundedPreceding
                    && (wf.frame.end == UnboundedFollowing || wf.frame.has_range_offset()) =>
            {
                // A shrinking suffix and a growing prefix implement a two-stack
                // sliding aggregate. Rebuild only after the suffix is exhausted.
                // The reverse sweeps therefore cover disjoint row ranges.
                if self.extrema.as_ref().is_none_or(|x| lo >= x.limit) {
                    self.extrema = None;
                    self.extrema =
                        Some(Box::new(SuffixExtrema::build(wf, lo, hi + 1, replay, ctx)?));
                    self.acc = StreamAggAcc::new(wf.func, wf.output_type).unwrap();
                    self.end = hi + 1;
                }
                self.reduce(wf, self.end..hi + 1, 1, replay, ctx)?;
                self.end = hi + 1;
                let suffix = self.extrema.as_mut().unwrap().get(wf, lo, replay, ctx)?;
                let prefix = self.acc.current_value()?;
                if matches!(prefix, Value::Null) {
                    return Ok(suffix);
                }
                if matches!(suffix, Value::Null) {
                    return Ok(prefix);
                }
                let pair = (OrdValue(suffix), OrdValue(prefix));
                return Ok(if wf.func == Min {
                    pair.0.min(pair.1).0
                } else {
                    pair.0.max(pair.1).0
                });
            }
            _ => {}
        }
        if wf.frame.end == UnboundedFollowing {
            // The first nonempty frame contains the entire active suffix.
            // Subtract each departing row exactly once, including NaN and infinity.
            if !self.initialized {
                self.reduce(wf, lo..hi + 1, 1, replay, ctx)?;
            } else {
                self.reduce(wf, self.cursor..lo, -1, replay, ctx)?;
            }
            self.cursor = lo;
        } else if wf.frame.start == UnboundedPreceding {
            self.reduce(wf, self.cursor..hi + 1, 1, replay, ctx)?;
            self.cursor = hi + 1;
        } else if wf.frame.has_range_offset() && !matches!(wf.func, Min | Max) {
            self.reduce(wf, self.cursor..lo.min(self.end), -1, replay, ctx)?;
            self.reduce(wf, self.end.max(lo)..hi + 1, 1, replay, ctx)?;
            self.cursor = lo;
            self.end = hi + 1;
        } else if !self.initialized || self.cursor != lo || self.end != hi + 1 {
            self.end = hi + 1;
            // RANGE CURRENT ROW .. CURRENT ROW, with peers spanning any
            // number of blocks. Every row of the peer sees the same result.
            self.acc = StreamAggAcc::new(wf.func, wf.output_type).unwrap();
            self.reduce(wf, lo..hi + 1, 1, replay, ctx)?;
            self.cursor = lo;
        }
        self.initialized = true;
        self.acc.current_value()
    }

    pub(super) fn emit(
        &mut self,
        wf: &VecWindowFunc,
        rows: &RecordBatch,
        start: usize,
        replay: &mut SpilledWindowRows<'_>,
        ctx: &ExecContext<'_>,
        output: &mut MemoryReservation,
    ) -> Result<ArrayRef> {
        let mut work = ctx.reserve_memory("window_replay_values");
        work.try_grow(rows.num_rows().saturating_mul(size_of::<Value>()))?;
        let mut values = Vec::with_capacity(rows.num_rows());
        let nth = match wf.func {
            WindowFuncKind::NthValue => Some(wf.args[1].eval(rows, ctx.params)?),
            _ => None,
        };
        for row in 0..rows.num_rows() {
            let pos = start + row;
            if ctx.is_cancelled() {
                return Err(Error::Cancelled);
            }
            let value = match &nth {
                Some(n) => {
                    let (lo, hi) = Self::bounds(wf, pos, replay).unwrap_or((1, 0));
                    match nth_target(n.value_at(row)?, lo, hi)? {
                        Some(target) => {
                            let (batch, row) = replay.block_at(target, ctx)?;
                            eval_window_row(wf, batch, row, ctx.params)?
                        }
                        None => Value::Null,
                    }
                }
                None => self.value(wf, pos, replay, ctx)?,
            };
            work.try_grow(value_payload_bytes(&value))?;
            values.push(value);
        }
        window_values_to_array(&values, wf.output_type, output)
    }
}

/// Reverse sweep stores only the *position* of the winning row beyond
/// each block. Reconstruct the local suffix positions one block at a time.
/// Repeated long strings never multiply with the number of frame endpoints.
struct SuffixExtrema {
    base: usize,
    limit: usize,
    after: Vec<Option<usize>>,
    block: Option<usize>,
    winners: Vec<Option<usize>>,
    memory: MemoryReservation,
}

impl SuffixExtrema {
    fn build(
        wf: &VecWindowFunc,
        first: usize,
        limit: usize,
        replay: &mut SpilledWindowRows<'_>,
        ctx: &ExecContext<'_>,
    ) -> Result<Self> {
        let mut memory = ctx.reserve_memory("window_reverse_index");
        let base = replay.blocks.partition_point(|entry| entry.end <= first);
        let count = replay.blocks.partition_point(|entry| entry.end < limit) + 1 - base;
        memory.try_grow(count.saturating_mul(size_of::<Option<usize>>()))?;
        let mut after = vec![None; count];
        let mut best = None;
        let mut payload = ctx.reserve_memory("window_reverse_winner");
        for block in (base..base + count).rev() {
            let end = replay.blocks[block].end.min(limit);
            if end <= first {
                break;
            }
            after[block - base] = best.as_ref().map(|(i, _)| *i);
            let begin = if block == 0 {
                0
            } else {
                replay.blocks[block - 1].end
            };
            Self::sweep(
                wf,
                begin.max(first)..end,
                replay,
                ctx,
                &mut best,
                &mut payload,
                |_| {},
            )?;
        }
        Ok(Self {
            base,
            limit,
            after,
            block: None,
            winners: Vec::new(),
            memory,
        })
    }

    fn sweep(
        wf: &VecWindowFunc,
        range: std::ops::Range<usize>,
        replay: &mut SpilledWindowRows<'_>,
        ctx: &ExecContext<'_>,
        best: &mut Option<(usize, OrdValue)>,
        payload: &mut MemoryReservation,
        mut emit: impl FnMut(Option<usize>),
    ) -> Result<()> {
        if ctx.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let (batch, start) = replay.block_at(range.start, ctx)?;
        let slice = batch.slice(start, range.len());
        let args = eval_window_aggregate_arg(wf, &slice, ctx.params)?;
        let mut work = ctx.reserve_memory("window_reverse_args");
        work.try_grow(super::super::sort::owned_column_bytes(&args, &slice))?;
        for (i, pos) in range.enumerate().rev() {
            let v = OrdValue(args.value_at(i)?);
            if !matches!(v.0, Value::Null)
                && best.as_ref().is_none_or(|(_, old)| {
                    if wf.func == WindowFuncKind::Min {
                        v < *old
                    } else {
                        v > *old
                    }
                })
            {
                payload.resize(value_payload_bytes(&v.0))?;
                *best = Some((pos, v));
            }
            emit(best.as_ref().map(|(pos, _)| *pos));
        }
        Ok(())
    }

    fn get(
        &mut self,
        wf: &VecWindowFunc,
        lo: usize,
        replay: &mut SpilledWindowRows<'_>,
        ctx: &ExecContext<'_>,
    ) -> Result<Value> {
        let block = replay.blocks.partition_point(|entry| entry.end <= lo);
        let end = replay.blocks[block].end.min(self.limit);
        if self.block != Some(block) {
            self.winners = Vec::new();
            self.memory
                .resize((self.after.len() + end - lo).saturating_mul(size_of::<Option<usize>>()))?;
            self.winners.reserve_exact(end - lo);
            let mut payload = ctx.reserve_memory("window_reverse_winner");
            let mut best = if let Some(pos) = self.after[block - self.base] {
                let (batch, row) = replay.block_at(pos, ctx)?;
                let v = eval_window_row(wf, batch, row, ctx.params)?;
                payload.try_grow(value_payload_bytes(&v))?;
                Some((pos, OrdValue(v)))
            } else {
                None
            };
            Self::sweep(wf, lo..end, replay, ctx, &mut best, &mut payload, |v| {
                self.winners.push(v)
            })?;
            self.block = Some(block);
        }
        if let Some(target) = self.winners[end - lo - 1] {
            let (batch, row) = replay.block_at(target, ctx)?;
            eval_window_row(wf, batch, row, ctx.params)
        } else {
            Ok(Value::Null)
        }
    }
}
